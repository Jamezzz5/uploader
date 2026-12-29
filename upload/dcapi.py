import os
import re
import sys
import json
import time
import logging
import requests
import pandas as pd
import upload.utils as utl
from requests_oauthlib import OAuth2Session

dcm_path = 'dcm'
config_path = os.path.join(utl.config_file_path, dcm_path)

base_url = 'https://www.googleapis.com/dfareporting'

# Tracking ads need no creative — used for 1x1 placements whose tags
# are trafficked into other platforms (FB/AW/Reddit). A named one gets a
# tracking creative, which has no asset.
TRACKING_AD_TYPE = 'AD_SERVING_TRACKING'
TRACKING_CREATIVE_TYPE = 'TRACKING_TEXT'
DEFAULT_TAG_FORMAT = 'PLACEMENT_TAG_TRACKING'
DEFAULT_PRICING_TYPE = 'PRICING_TYPE_CPM'
NANOS = 10 ** 9
PERIOD_EXAMPLE = '2026-10-01:2026-10-31:500000:4.5'
PERIOD_SHAPE = ('Pricing period "{period}" is not start:end:units:rate '
                f'with YYYY-MM-DD dates, such as {PERIOD_EXAMPLE}.')
PERIOD_OUTSIDE = ("Pricing period {period} is outside the placement's "
                  'dates, {start} to {end}. Move the period or the '
                  "placement's start and end dates.")
FLIGHTED_PERIODS = ('CM360 works out the pricing periods of a flighted '
                    'placement itself, so change them in CM360.')
_PERIOD_UNITS = re.compile(r'[0-9]*')
_PERIOD_RATE = re.compile(r'([0-9]+)(?:\.([0-9]{1,9}))?')

# Extension -> creativeAssets assetIdentifier type. Images cover the
# standard display path; anything else best-efforts to HTML.
_ASSET_TYPE_BY_EXT = {
    '.png': 'HTML_IMAGE', '.jpg': 'HTML_IMAGE', '.jpeg': 'HTML_IMAGE',
    '.gif': 'HTML_IMAGE', '.html': 'HTML', '.zip': 'HTML',
}

_SIZE_TOKEN = re.compile(r'(\d{2,4})\s*[xX]\s*(\d{2,4})')

CAMPAIGN_ID_DICTS = {'placement': 'place_dict', 'ad': 'ad_dict',
                     'creative': 'creative_dict'}

ARCHIVED_PLACEMENT_STATUSES = frozenset((
    'PLACEMENT_STATUS_ARCHIVED', 'PLACEMENT_STATUS_PERMANENTLY_ARCHIVED'))

_LIVE_ENTITIES = {
    'Campaign': ('campaigns', None, 'advertiserId'),
    'Adset': ('placements', 'campaignIds', 'campaignId'),
    'Ad': ('ads', 'placementIds', 'placementAssignments.0.placementId'),
}


def placement_archived(place):
    """Whether a ``get_place_id_dict`` row is archived, which CM360 keeps
    listing beside a live placement of the same name."""
    return place.get('activeStatus') in ARCHIVED_PLACEMENT_STATUSES


def creative_names(cell):
    """The creative names an ad's ``|`` separated cell lists, each once."""
    return list(dict.fromkeys(utl.pipe_list(cell)))


def campaign_lookup(api, dcm_object, campaign_id):
    """``api``'s ``dcm_object`` name lookup for ``campaign_id``, re-listed
    when another campaign of the run filled it; one set by hand is kept."""
    attr = CAMPAIGN_ID_DICTS[dcm_object]
    scope = getattr(api, 'id_dict_scope', {}).get(attr, str(campaign_id))
    if scope != str(campaign_id) or not getattr(api, attr):
        api.set_id_dict(dcm_object=dcm_object, filter_id=campaign_id)
    return getattr(api, attr)


def campaign_advertiser_id(api, campaign_id):
    """The advertiser the campaign listing files ``campaign_id`` under,
    which ``get_dict_from_page`` keeps as the row's ``parent``."""
    if not api.cam_dict:
        api.set_id_dict(dcm_object='campaign')
    return api.cam_dict.get(str(campaign_id), {}).get('parent')


def tracking_creative_id(api, campaign_id, name):
    """The advertiser's tracking creative ``name``, inserted when it has
    none, associated with ``campaign_id`` so a tracking ad there can
    assign it; ``None`` when a call fails."""
    advertiser_id = campaign_advertiser_id(api, campaign_id)
    if not advertiser_id:
        return None
    found = api.get_id(api.get_creative_id_dict(
        advertiser_id=advertiser_id, search=name,
        types=[TRACKING_CREATIVE_TYPE]), name)
    creative_id = (found[0] if found
                   else api.create_tracking_creative(name, advertiser_id))
    if not creative_id or not api.associate_creative(
            campaign_id, creative_id):
        return None
    api.creative_dict[creative_id] = {'parent': advertiser_id, 'name': name}
    return creative_id


def _response_id(r, label, key='id'):
    """The ``key`` a create call returned, else ``None`` with a
    warning."""
    try:
        resp = r.json() if r is not None else {}
    except (ValueError, AttributeError):
        resp = {}
    if not isinstance(resp, dict) or key not in resp:
        logging.warning(f'{label} not created. Response: {resp}')
        return None
    return resp[key]


def _asset_type_for(file_name):
    ext = os.path.splitext(str(file_name))[1].lower()
    return _ASSET_TYPE_BY_EXT.get(ext, 'HTML_IMAGE')


def _size_from_name(file_name):
    """``{'width', 'height'}`` from the ad-ops size token in a creative
    filename (e.g. ``banner_300x250.jpg``), or ``None`` — DCM can also
    detect size from the image asset itself."""
    match = _SIZE_TOKEN.search(str(file_name))
    if not match:
        return None
    return {'width': int(match.group(1)), 'height': int(match.group(2))}


def _multipart_related(metadata, media, boundary='lqapp_creative'):
    """``(body, content_type)`` for a Google ``uploadType=multipart``
    request: a JSON metadata part plus the media bytes. Built by hand —
    requests only generates multipart/form-data."""
    parts = [
        '--{}\r\nContent-Type: application/json; charset=UTF-8\r\n\r\n'
        '{}\r\n'.format(boundary, json.dumps(metadata)).encode(),
        '--{}\r\nContent-Type: application/octet-stream\r\n\r\n'.format(
            boundary).encode() + media + b'\r\n',
        '--{}--\r\n'.format(boundary).encode(),
    ]
    return b''.join(parts), 'multipart/related; boundary={}'.format(boundary)


def _fail_from_dcm(result, body, http_status=None):
    """Apply DCM's error envelope to a result."""
    err = body.get('error') or {}
    return utl.fail_result(
        result, err.get('message') or 'Unknown error from DCM',
        err.get('code') or http_status)


def _fail_if_refused(result, response):
    """Mark a result failed when DCM refuses the request.

    An HTTP refusal often carries no error envelope, so a body-only
    check would read a rejected write back as a success.
    """
    body = utl.response_body(response)
    status = getattr(response, 'status_code', None)
    if response is not None and not body.get('error') and (status or 0) < 400:
        return result
    return _fail_from_dcm(result, body, status)


def _populate_dcm_result(result, response):
    """Fill ``result`` with platform_id / status / error from a DCM
    create response. Mirrors ``awapi._populate_aw_result``.
    """
    body = utl.response_body(response)
    if 'id' in body:
        result['platform_id'] = body['id']
        result['status'] = 'created'
        return
    _fail_from_dcm(
        result, body, getattr(response, 'status_code', None))


def ad_time(value, end=False):
    """An ad flight cell as the UTC instant CM360 takes, ``''`` when blank
    or unreadable; a bare end date serves through 23:59:59 Pacific."""
    try:
        return utl.flight_utc(value, end_of_day=end).isoformat()
    except utl.FLIGHT_TIME_ERRORS:
        return ''


def _iso_day(value):
    """``value`` as CM360 spells a date, '' when it is not one."""
    parsed = pd.to_datetime(str(value), errors='coerce')
    return '' if pd.isnull(parsed) else parsed.strftime('%Y-%m-%d')


def _to_dcm_date(col, value):
    """Normalize a spreadsheet value to CM360's date format."""
    day = _iso_day(value)
    if not day:
        raise ValueError(f'Unparseable date for {col}: {value!r}')
    return day


def testing_start(cell):
    """The ``testingStartDate`` a cell asks for, '' when blank."""
    if not str(cell or '').strip():
        return ''
    return _to_dcm_date('testingStartDate', cell)


def rate_nanos(rate):
    """A rate in currency units as CM360's ``rateOrCostNanos`` string,
    worked on the digits since a float would round the nanos."""
    match = _PERIOD_RATE.fullmatch(str(rate).strip())
    if not match:
        raise ValueError(f'{rate!r} is not a rate such as 4.5.')
    whole, decimals = match.group(1), match.group(2) or ''
    return str(int(whole) * NANOS + int(decimals.ljust(9, '0')))


def nanos_rate(nanos):
    """CM360's ``rateOrCostNanos`` in currency units, '' when none."""
    if nanos in (None, ''):
        return ''
    whole, decimals = divmod(int(nanos), NANOS)
    return f'{whole}.{decimals:09d}'.rstrip('0').rstrip('.')


def _pricing_period(token):
    """One ``start:end:units:rate`` period in CM360's own shape."""
    try:
        start, end, units, rate = (part.strip() for part in token.split(':'))
        if (not _PERIOD_UNITS.fullmatch(units)
                or any(_iso_day(day) != day for day in (start, end))):
            raise ValueError(token)
        nanos = rate_nanos(rate) if rate else ''
    except ValueError:
        raise ValueError(PERIOD_SHAPE.format(period=token)) from None
    if end < start:
        raise ValueError(f'Pricing period "{token}" ends before it starts.')
    period = {'startDate': start, 'endDate': end}
    if units:
        period['units'] = str(int(units))
    if nanos:
        period['rateOrCostNanos'] = nanos
    return period


def pricing_periods(cell):
    """The ``pricingPeriods`` a cell of ``|`` separated
    ``start:end:units:rate`` periods lists, int64s as strings."""
    return [_pricing_period(token) for token in utl.pipe_list(cell)]


def pricing_periods_cell(periods):
    """The cell :func:`pricing_periods` reads back into ``periods``."""
    return '|'.join(_period_token(period) for period in periods or [])


def _period_token(period):
    units = period.get('units')
    return ':'.join((
        _to_dcm_date('startDate', period.get('startDate')),
        _to_dcm_date('endDate', period.get('endDate')),
        '' if units in (None, '') else str(int(units)),
        nanos_rate(period.get('rateOrCostNanos'))))


def placed_periods(cell, start, end):
    """The cell's pricing periods, refusing one outside the placement's
    ``start`` to ``end`` before anything is sent."""
    return _periods_within(pricing_periods(cell), start, end)


def _periods_within(periods, start, end):
    first, last = _iso_day(start), _iso_day(end)
    for period in periods:
        if ((first and period['startDate'] < first)
                or (last and period['endDate'] > last)):
            raise ValueError(PERIOD_OUTSIDE.format(
                period=_period_token(period),
                start=first or 'no start', end=last or 'no end'))
    return periods


def prices_no_period(schedule):
    """Whether the live ``schedule`` has no period but the one CM360
    makes itself, spanning its dates with no units and no rate."""
    periods = schedule.get('pricingPeriods') or []
    if len(periods) != 1:
        return not periods
    period = periods[0]
    return (all(_iso_day(period.get(key)) == _iso_day(schedule.get(key))
                for key in ('startDate', 'endDate'))
            and not int(period.get('units') or 0)
            and not int(period.get('rateOrCostNanos') or 0))


def _replacing_periods(schedule, periods):
    """``periods`` replacing the live ``schedule``'s, each keeping the
    comment the live period on the same dates carries."""
    if schedule.get('flighted'):
        raise ValueError(FLIGHTED_PERIODS)
    _periods_within(periods, schedule.get('startDate'),
                    schedule.get('endDate'))
    comments = {
        (_iso_day(live.get('startDate')), _iso_day(live.get('endDate'))):
        live.get('pricingComment')
        for live in schedule.get('pricingPeriods') or []}
    for period in periods:
        comment = comments.get((period['startDate'], period['endDate']))
        if comment:
            period['pricingComment'] = comment
    return periods


class DcApi(object):
    version = '5'
    token_ttl = 3000

    def __init__(self, config_file=None):
        self.config_file = config_file
        self.config = None
        self.client_id = None
        self.client_secret = None
        self.access_token = None
        self.refresh_token = None
        self.refresh_url = None
        self.usr_id = None
        self.report_id = None
        self.config_list = None
        self.client = None
        self.client_time = 0
        self.lp_dict = {}
        self.site_dict = {}
        self.cam_dict = {}
        self.place_dict = {}
        self.tag_dict = {}
        self.ad_dict = {}
        self.creative_dict = {}
        self.directory_site_dict = {}
        self.id_dict_scope = {}
        self.df = pd.DataFrame()
        self.r = None
        if self.config_file:
            self.input_config(self.config_file)

    def input_config(self, config):
        if str(config) == 'nan':
            logging.warning('Config file name not in vendor matrix.  '
                            'Aborting.')
            sys.exit(0)
        logging.info('Loading DC config file: {}'.format(config))
        self.config_file = os.path.join(config_path, config)
        self.load_config()
        self.check_config()

    def load_config(self):
        try:
            with open(self.config_file, 'r') as f:
                self.config = json.load(f)
        except IOError:
            logging.error('{} not found.  Aborting.'.format(self.config_file))
            sys.exit(0)
        self.client_id = self.config['client_id']
        self.client_secret = self.config['client_secret']
        self.access_token = self.config['access_token']
        self.refresh_token = self.config['refresh_token']
        self.refresh_url = self.config['refresh_url']
        self.usr_id = self.config['usr_id']
        self.config_list = [self.config, self.client_id, self.client_secret,
                            self.refresh_token, self.refresh_url, self.usr_id]

    def check_config(self):
        for item in self.config_list:
            if item == '':
                logging.warning('{} not in DC config file.'
                                'Aborting.'.format(item))
                sys.exit(0)

    def get_client(self):
        """Refresh the OAuth token and build the session, which
        :meth:`make_request` reuses for ``token_ttl`` seconds -- Google's
        token lives an hour, and refreshing per request doubled latency.
        """
        token = {'access_token': self.access_token,
                 'refresh_token': self.refresh_token,
                 'token_type': 'Bearer',
                 'expires_in': 3600,
                 'expires_at': 1504135205.73}
        extra = {'client_id': self.client_id,
                 'client_secret': self.client_secret}
        self.client = OAuth2Session(self.client_id, token=token)
        token = self.client.refresh_token(self.refresh_url, **extra)
        self.client = OAuth2Session(self.client_id, token=token)
        self.client_time = time.time()

    def create_url(self, entity=None):
        vers_url = '/v{}'.format(self.version)
        usr_url = '/userprofiles/{}/'.format(self.usr_id)
        full_url = (base_url + vers_url + usr_url)
        if entity:
            full_url += entity
        return full_url

    @staticmethod
    def get_id(dict_o, match, dict_two=None, match_two=None, parent_id=None,
               match_name='name', parent_name='parent'):
        if parent_id:
            id_list = [k for k, v in dict_o.items() if v[match_name] == match
                       and str(v[parent_name]) == str(parent_id)]
        else:
            id_list = [k for k, v in dict_o.items() if v[match_name] == match]
        if dict_two is not None:
            id_list = [k for k, v in dict_two.items() if v[match_name] == match_two
                       and v[parent_name] == id_list[0]]
        return id_list

    def get_id_dict(self, entity=None, parent=None, fields=None, nest=None,
                    resp_entity=None, request_filter=None,
                    request_method='get'):
        url = self.create_url(entity)
        id_dict = {}
        if request_filter:
            params = request_filter
        else:
            params = {}
        next_page = True
        next_page_token = None
        while next_page:
            if next_page_token:
                params['pageToken'] = next_page_token
            r = self.make_request(url, method=request_method, params=params)
            id_dict = self.get_dict_from_page(
                id_dict=id_dict, page=r.json(), parent=list(parent.values())[0],
                fields=list(fields.values()), nest=nest, entity=resp_entity)
            if 'nextPageToken' in r.json():
                next_page_token = r.json()['nextPageToken']
            else:
                next_page = False
        return id_dict

    @staticmethod
    def get_dict_from_page(id_dict, page, parent, fields=None, nest=None,
                           entity=None):
        resp_fields = [parent]
        if fields:
            resp_fields += fields
        if entity and entity in page:
            for x in page[entity]:
                if nest:
                    if entity == 'placementTags':
                        if nest not in x:
                            x[nest] = [{}]
                        x[nest] = x[nest][0]
                        x[nest]['id'] = x[parent]
                    x = x[nest]
                new_dict = {}
                new_key = x['id']
                for y in resp_fields:
                    dict_key = 'parent' if y == parent else y.replace('.', '')
                    if y in x:
                        dict_val = x[y]
                        new_dict[dict_key] = dict_val
                id_dict.update({new_key: new_dict})
        return id_dict

    def get_lp_id_dict(self, ids=None):
        """Landing pages by id; ``ids`` lists only those."""
        parent = {'advertiserId': 'advertiserId'}
        fields = {'id': 'id', 'url': 'url'}
        lp_dict = self.get_id_dict(entity='advertiserLandingPages',
                                   parent=parent, fields=fields,
                                   resp_entity='landingPages',
                                   request_filter=(
                                       {'ids': ids} if ids else None))
        return lp_dict

    def get_cam_id_dict(self):
        parent = {'advertiserId': 'advertiserId'}
        fields = {'id': 'id', 'name': 'name',
                  'clickThroughUrlSuffixProperties':
                  'clickThroughUrlSuffixProperties'}
        cam_dict = self.get_id_dict(entity='campaigns', parent=parent,
                                    fields=fields, resp_entity='campaigns')
        return cam_dict

    def get_place_id_dict(self, campaign_id):
        parent = {'campaignId': 'campaignId'}
        # size/tagFormats let the ad level detect tracking placements.
        fields = {'id': 'id', 'name': 'name', 'size': 'size',
                  'tagFormats': 'tagFormats', 'siteId': 'siteId',
                  'activeStatus': 'activeStatus'}
        request_filter = {'campaignIds': campaign_id}
        place_dict = self.get_id_dict(entity='placements', parent=parent,
                                      fields=fields, resp_entity='placements',
                                      request_filter=request_filter)
        return place_dict

    def get_tag_id_dict(self, campaign_id):
        """Retain every tag variant while preserving the click-only API."""
        response = self.make_request(
            self.create_url('placements/generatetags'), method='post',
            params={'campaignId': campaign_id})
        response.raise_for_status()
        data = response.json()
        if 'error' in data:
            raise ValueError(str(data['error']))
        result = {}
        for item in data.get('placementTags', []):
            variants = item.get('tagDatas') or []
            first = dict(variants[0]) if variants else {}
            first['variants'] = variants
            result[item['placementId']] = first
        return result

    def get_site_id_dict(self, ids=None):
        """Sites by id; ``ids`` lists only those."""
        parent = {'accountId': 'accountId'}
        fields = {'id': 'id', 'name': 'name'}
        site_dict = self.get_id_dict(entity='sites', parent=parent,
                                     fields=fields, resp_entity='sites',
                                     request_filter=(
                                         {'ids': ids} if ids else None))
        return site_dict

    def get_directory_site_id_dict(self, name):
        entity_name = 'directorySites'
        parent = {'advertiserId': 'advertiserId'}
        fields = {'id': 'id', 'url': 'url'}
        request_filter = {'searchString': name}
        site_dict = self.get_id_dict(entity=entity_name, fields=fields,
                                     resp_entity=entity_name, parent=parent,
                                     request_filter=request_filter)
        return site_dict

    def get_creative_id_dict(self, advertiser_id=None, campaign_id=None,
                             search=None, types=None):
        parent = {'advertiserId': 'advertiserId'}
        fields = {'id': 'id', 'name': 'name'}
        request_filter = {}
        if campaign_id:
            request_filter['campaignId'] = campaign_id
        elif advertiser_id:
            request_filter['advertiserId'] = advertiser_id
        if search:
            request_filter['searchString'] = search
        if types:
            request_filter['types'] = list(types)
        return self.get_id_dict(
            entity='creatives', parent=parent, fields=fields,
            resp_entity='creatives',
            request_filter=request_filter or None)

    def get_ad_id_dict(self, campaign_id=None):
        parent = {'campaignId': 'campaignId'}
        fields = {'id': 'id', 'name': 'name'}
        request_filter = {'campaignIds': campaign_id} if campaign_id else None
        return self.get_id_dict(
            entity='ads', parent=parent, fields=fields,
            resp_entity='ads', request_filter=request_filter)

    def set_id_dict(self, dcm_object=None, filter_id=None):
        if dcm_object in CAMPAIGN_ID_DICTS:
            self.id_dict_scope[CAMPAIGN_ID_DICTS[dcm_object]] = str(filter_id)
        if dcm_object == 'landing_page':
            self.lp_dict = self.get_lp_id_dict()
        if dcm_object == 'campaign':
            self.cam_dict = self.get_cam_id_dict()
        if dcm_object == 'placement':
            self.place_dict = {
                pid: place
                for pid, place in self.get_place_id_dict(filter_id).items()
                if not placement_archived(place)}
        if dcm_object == 'site':
            self.site_dict = self.get_site_id_dict()
        if dcm_object == 'directorySites':
            self.directory_site_dict = self.get_directory_site_id_dict(
                filter_id)
        if dcm_object == 'tags':
            self.tag_dict = self.get_tag_id_dict(filter_id)
        if dcm_object == 'creative':
            self.creative_dict = self.get_creative_id_dict(
                campaign_id=filter_id)
        if dcm_object == 'ad':
            self.ad_dict = self.get_ad_id_dict(campaign_id=filter_id)

    def list_recent(self, level, limit=25, parent_ids=None):
        """The profile's ``level`` objects for the copy-from-account
        picker: one page by id descending (CM360 sorts by ID or NAME
        only), then by change time where the rows carry one."""
        if level not in _LIVE_ENTITIES:
            return []
        entity, parent_filter, parent_key = _LIVE_ENTITIES[level]
        params = {'sortField': 'ID', 'sortOrder': 'DESCENDING',
                  'maxResults': limit}
        if parent_ids and parent_filter:
            params[parent_filter] = [str(x) for x in parent_ids]
        response = self.make_request(self.create_url(entity), method='get',
                                     params=params)
        return utl.recent_rows(
            utl.response_body(response).get(entity) or [], limit,
            parent_key=parent_key, created_key='createInfo.time',
            updated_key='lastModifiedInfo.time')

    def create_entity(self, entity, entity_name=''):
        url = self.create_url(entity_name)
        r = self.make_request(url, method='post', body=entity.upload_dict)
        if 'error' in r.json():
            msg = '{} not uploaded. \n Response: {} \n Body: {}'.format(
                entity_name, r.json(), entity.upload_dict)
            logging.warning(msg)
        return r

    def make_request(self, url, method, params=None, body=None,
                     rebuilt=False):
        """Send one request, building the session when it is missing or
        its token is nearly spent. A connection the server closed while
        idle rebuilds the session and retries once; SSLError keeps its own
        branch above, being a handshake to wait out, not a dead socket.

        :param rebuilt: the retry has happened; raise instead of looping
        :return: the response
        """
        if not self.client or time.time() - self.client_time > self.token_ttl:
            self.get_client()
        try:
            self.r = self.raw_request(url, method, params, body)
        except requests.exceptions.SSLError as e:
            logging.warning('Warning SSLError as follows {}'.format(e))
            time.sleep(30)
            self.r = self.make_request(url, method, params, body)
        except (requests.exceptions.ConnectionError,
                requests.exceptions.ChunkedEncodingError) as e:
            if rebuilt:
                raise
            logging.warning(
                'Connection dropped, rebuilding session: {}'.format(e))
            self.get_client()
            self.r = self.make_request(url, method, params, body,
                                       rebuilt=True)
        return self.r

    def get_account_id(self):
        """The CM360 account/network id for the configured user profile,
        resolved from the userprofiles resource (``None`` on failure).
        Used to build modern trafficking deep-links, which key on the
        network account rather than the advertiser."""
        try:
            r = self.make_request(self.create_url(), method='get')
            body = r.json() if r is not None else {}
            return (body or {}).get('accountId') if isinstance(
                body, dict) else None
        except Exception:
            return None

    def probe_account(self):
        """(ok, message) — verify the user profile is reachable, for
        the live pre-flight checks."""
        try:
            r = self.make_request(
                self.create_url('accountPermissions'), method='get')
            body = r.json() if r is not None else {}
            err = (body or {}).get('error')
            if err:
                return False, str(err.get('message') or err)
            return True, ''
        except Exception as e:
            return False, str(e)

    def update_statuses(self, object_level, platform_ids, activate=True):
        """Toggle DCM ads' ``active`` flag. Campaigns and placements
        have no paused state — Ad is the only level with one. Returns
        one dict per id: {'platform_id', 'status'
        ('updated'|'failed'), 'error_code', 'error_message'}."""
        if object_level != 'Ad':
            msg = (f'DCM {object_level} objects have no paused state — '
                   'only ads can be toggled.')
            return [utl.fail_result(utl.new_update_result(pid), msg)
                    for pid in platform_ids]
        url = self.create_url('ads')
        results = []
        for pid in platform_ids:
            result = utl.new_update_result(pid)
            try:
                _fail_if_refused(result, self.make_request(
                    url, method='patch', params={'id': pid},
                    body={'active': bool(activate)}))
            except Exception as e:
                utl.fail_result(result, e)
            results.append(result)
        return results

    update_segments_by_level = {'Campaign': 'campaigns',
                                'Adset': 'placements', 'Ad': 'ads'}

    def update_object(self, object_level, platform_id, changes,
                      context=None):
        """Push one object's whitelisted edits in a single PATCH."""
        result = utl.new_update_result(platform_id)
        try:
            segment, body = self.update_request(
                object_level, platform_id, changes)
            _fail_if_refused(result, self.make_request(
                self.create_url(segment), method='patch',
                params={'id': platform_id}, body=body))
        except Exception as e:
            utl.fail_result(result, e)
        return result

    def update_request(self, object_level, platform_id, changes):
        """Build a complete ``(collection, body)`` update request."""
        segment = self.update_segments_by_level.get(object_level)
        fields = UPDATE_COLUMN_FIELDS.get(object_level)
        if not segment or not fields:
            raise ValueError(
                f'No update support for DCM level: {object_level}')
        body = {}
        dates = {}
        periods = None
        for col, value in (changes or {}).items():
            if col not in fields:
                raise ValueError(f'Column not updatable: {col}')
            if col in DATE_UPDATE_COLS:
                dates[fields[col]] = _to_dcm_date(col, value)
            elif col == PlacementUpload.pricingPeriods:
                periods = pricing_periods(value)
                if not periods:
                    raise ValueError('Type at least one pricing period, '
                                     f'such as {PERIOD_EXAMPLE}.')
            elif object_level == 'Ad' and col in ('startTime', 'endTime'):
                stamp = ad_time(value, end=col == 'endTime')
                if not stamp:
                    raise ValueError('Enter a valid ad flight date and time.')
                body[fields[col]] = stamp
            else:
                body[fields[col]] = str(value)
        if not body and not dates and periods is None:
            raise ValueError('No changes supplied.')
        if (dates or periods is not None) and object_level == 'Adset':
            body['pricingSchedule'] = self._live_pricing_schedule(
                platform_id, dates, periods)
        elif dates:
            body.update(dates)
        return segment, body

    def _live_pricing_schedule(self, platform_id, dates, periods=None):
        """Overlay dates and changed ``periods`` on a placement's whole
        pricing schedule, as a part sent alone could drop the rest."""
        placement = self.get_placement(platform_id)
        schedule = placement.get('pricingSchedule')
        if not isinstance(schedule, dict) or not schedule:
            err = placement.get('error') or {}
            detail = (err.get('message')
                      or 'no pricingSchedule in the response')
            what = 'dates' if periods is None else 'pricing periods'
            raise ValueError(
                'Could not read the live placement to update its '
                f'{what} ({detail}) — refusing to guess the '
                'pricingSchedule.')
        schedule = dict(schedule)
        schedule.update(dates)
        if periods is not None:
            schedule['pricingPeriods'] = _replacing_periods(schedule, periods)
        return schedule

    def get_placement(self, platform_id):
        """One placement resource by id (``placements/{id}``), parsed
        to a dict (empty on an unparseable response)."""
        url = self.create_url(f'placements/{platform_id}')
        return utl.response_body(self.make_request(url, method='get'))

    def raw_request(self, url, method, params=None, body=None):
        if not params:
            params = {}
        if body:
            if method == 'get':
                self.r = self.client.get(url, params=params, json=body)
            elif method == 'post':
                self.r = self.client.post(url, params=params, json=body)
            elif method == 'patch':
                self.r = self.client.patch(url, params=params, json=body)
        else:
            if method == 'get':
                self.r = self.client.get(url, params=params)
            elif method == 'post':
                self.r = self.client.post(url, params=params)
        return self.r

    def request_error(self):
        logging.warning('Unknown error: {}'.format(self.r.text))
        sys.exit(0)

    def upload_creative(self, file_path, advertiser_id=None):
        """Insert a creative asset (multipart metadata + media) and
        wrap it in a DISPLAY creative named after the file, so ads can
        reference it. Returns ``{'id': creative_id, 'asset_name': ..}``.
        Wire format documented best-effort — validate on a real account
        before relying on it in live trafficking.
        """
        file_name = os.path.basename(file_path)
        metadata = Asset(file_name, _asset_type_for(file_name)).upload_dict
        upload_base = base_url.replace(
            'www.googleapis.com/dfareporting',
            'www.googleapis.com/upload/dfareporting')
        url = ('{}/v{}/userprofiles/{}/creativeAssets/{}/creativeAssets'
               '?uploadType=multipart'.format(
                   upload_base, self.version, self.usr_id,
                   advertiser_id or ''))
        self.get_client()
        with open(file_path, 'rb') as f:
            body, content_type = _multipart_related(metadata, f.read())
        r = self.client.post(
            url, data=body, headers={'Content-Type': content_type})
        try:
            resp = r.json() if r is not None else {}
        except (ValueError, AttributeError):
            resp = {}
        if not isinstance(resp, dict):
            resp = {}
        asset_ident = (resp.get('assetIdentifier')
                       or metadata['assetIdentifier'])
        creative_id = self.create_creative(
            file_name, asset_ident, advertiser_id,
            size=_size_from_name(file_name))
        return {'id': creative_id, 'asset_name': asset_ident.get('name')}

    def create_creative(self, name, asset_identifier, advertiser_id,
                        size=None):
        """Insert a DISPLAY creative wrapping an uploaded asset and
        return its id (``None`` on failure)."""
        body = {
            'name': str(name),
            'type': 'DISPLAY',
            'active': True,
            'creativeAssets': [{
                'assetIdentifier': asset_identifier,
                'role': 'PRIMARY',
            }],
        }
        if advertiser_id:
            body['advertiserId'] = int(advertiser_id)
        if size:
            body['size'] = size
        url = self.create_url('creatives')
        r = self.make_request(url, method='post', body=body)
        return _response_id(r, f'Creative {name}')

    def create_tracking_creative(self, name, advertiser_id):
        """Insert a tracking creative, which carries no asset, and
        return its id (``None`` on failure)."""
        body = {'name': str(name), 'type': TRACKING_CREATIVE_TYPE,
                'active': True, 'advertiserId': int(advertiser_id)}
        r = self.make_request(self.create_url('creatives'), method='post',
                              body=body)
        return _response_id(r, f'Tracking creative {name}')

    def associate_creative(self, campaign_id, creative_id):
        """Associate a creative with a campaign, which an ad there needs
        before it can assign it; whether CM360 accepted."""
        url = self.create_url(
            f'campaigns/{campaign_id}/campaignCreativeAssociations')
        r = self.make_request(url, method='post',
                              body={'creativeId': int(creative_id)})
        label = f'Campaign {campaign_id} creative {creative_id} association'
        return _response_id(r, label, key='creativeId') is not None


def merge_click_suffix(inherited, requested):
    """Append campaign parameters without losing inherited attribution;
    conflicting values raise, and percent macros are never decoded."""
    parts = [part for part in (inherited or '').strip('&').split('&')
             if part]
    known = dict(part.partition('=')[::2] for part in parts)
    for part in (requested or '').strip('&').split('&'):
        if not part:
            continue
        key, _, value = part.partition('=')
        if key in known and known[key] != value:
            raise ValueError(f'Conflicting {key} in campaign URL suffix.')
        if key not in known:
            parts.append(part)
            known[key] = value
    result = f"&{'&'.join(parts)}" if parts else ''
    if len(result) >= 128:
        raise ValueError('Campaign URL suffix must be under 128 characters.')
    return result


class CampaignUpload(object):
    name = 'name'
    advertiserId = 'advertiserId'
    defaultLandingPage = 'defaultLandingPage'
    sd = 'startDate'
    ed = 'endDate'
    clickThroughUrlSuffix = 'clickThroughUrlSuffix'
    snapshot_cols = [advertiserId, defaultLandingPage, sd, ed,
                     clickThroughUrlSuffix]

    @staticmethod
    def settings_from_live(fields):
        """The live campaign's advertiser as a level-file cell; the
        landing page and dates are the plan's."""
        return utl.live_settings(
            {CampaignUpload.advertiserId: fields.get('advertiserId')})

    @staticmethod
    def urls_from_live(fields):
        """The live campaign's links, read for reference, never copied."""
        return utl.live_settings({
            'landing_page_id': fields.get('defaultLandingPageId'),
            'click_suffix': utl.dig(fields, 'clickThroughUrlSuffixProperties'
                                            '.clickThroughUrlSuffix')})

    def __init__(self, config_file=None):
        self.config_file = config_file
        self.config = None
        if self.config_file:
            self.load_config(self.config_file)

    def load_config(self, config_file='campaign_upload.xlsx'):
        df = pd.read_excel(os.path.join(config_path, config_file))
        if self.name not in df.columns:
            logging.warning(
                '{} column missing from {}.  Skipping load.'.format(
                    self.name, config_file))
            self.config = {}
            return
        df = df.dropna(subset=[self.name])
        df = df.fillna('')
        df = utl.data_to_type(df, date_col=[self.sd, self.ed])
        for col in [self.sd, self.ed]:
            df[col] = df[col].dt.strftime('%Y-%m-%d')
        self.config = df.to_dict(orient='index')

    def set_campaign(self, campaign_id, api=None):
        cam = Campaign(self.config[campaign_id], api=api)
        return cam

    def upload_all_campaigns(self, api):
        total_camp = str(len(self.config))
        results = []
        for idx, c_id in enumerate(self.config):
            logging.info('Uploading campaign {} of {}.  '
                         'Campaign Name: {}'.format(idx + 1, total_camp, c_id))
            result = self.upload_campaign(api, c_id)
            result['pushed_values'] = utl.snapshot_values(
                self.config[c_id], self.snapshot_cols)
            results.append(result)
        logging.info('Pausing for 30s while campaigns finish uploading.')
        return results

    def upload_campaign(self, api, campaign_id):
        campaign = self.set_campaign(campaign_id, api)
        result = {
            'source_name': campaign.name,
            'object_level': 'Campaign',
            'uploader_type': 'DCM',
            'platform_id': None,
            'parent_platform_id': None,
            'status': None,
            'error_code': None,
            'error_message': None,
        }
        if not campaign.upload_dict:
            result['status'] = 'skipped_dep_missing'
            result['error_message'] = (
                'Missing advertiserId or defaultLandingPage')
            return result
        if campaign.check_exists(api):
            desired = campaign.upload_dict.get(
                'clickThroughUrlSuffixProperties')
            existing = (api.cam_dict.get(campaign.id) or {}).get(
                'clickThroughUrlSuffixProperties') or {}
            if desired and desired != existing:
                result['status'] = 'skipped_dep_missing'
                result['error_message'] = (
                    'Existing campaign has a different click-through '
                    'suffix. Review it in CM360 before continuing.')
                return result
            result['status'] = 'skipped_exists'
            result['platform_id'] = campaign.id
            return result
        _populate_dcm_result(
            result, api.create_entity(campaign, entity_name='campaigns'))
        if result['status'] == 'created':
            campaign.id = result['platform_id']
        return result


class Campaign(object):
    __slots__ = ['name', 'advertiserId', 'archived', 'defaultLandingPageId',
                 'startDate', 'endDate', 'upload_dict', 'api', 'id', 'upload',
                 'defaultLandingPage', 'clickThroughUrlSuffix']

    def __init__(self, cam_dict, api=None, upload=True):
        self.clickThroughUrlSuffix = ''
        self.defaultLandingPageId = None
        self.defaultLandingPage = None
        self.advertiserId = None
        self.id = None
        self.upload = upload
        for k in cam_dict:
            try:
                setattr(self, k, cam_dict[k])
            except AttributeError as e:
                logging.warning('AttributeError: {}'.format(e))
                continue
        self.api = api
        if self.api:
            self.get_landing_page_id(self.api)
        if self.upload:
            self.upload_dict = self.create_cam_dict()

    def create_cam_dict(self):
        if not self.advertiserId:
            logging.warning('{} needs advertiserId'.format(self.name))
            return {}
        if not self.defaultLandingPageId:
            logging.warning(
                '{} has no defaultLandingPageId; skipping upload. '
                'Set defaultLandingPage on the campaign row.'.format(
                    self.name))
            return {}
        cam_dict = {
            'name': '{}'.format(self.name),
            'archived': '{}'.format('false'),
            'startDate': '{}'.format(self.startDate),
            'endDate': '{}'.format(self.endDate),
            'advertiserId': int(self.advertiserId),
            'defaultLandingPageId': int(self.defaultLandingPageId),
            'euPoliticalAdsDeclaration': 'DOES_NOT_CONTAIN_EU_POLITICAL_ADS'
        }
        if self.clickThroughUrlSuffix:
            inherited = ''
            if self.api:
                response = self.api.make_request(
                    self.api.create_url(f'advertisers/{self.advertiserId}'),
                    method='get')
                response.raise_for_status()
                advertiser = response.json()
                if 'error' in advertiser:
                    raise ValueError(str(advertiser['error']))
                inherited = advertiser.get('clickThroughUrlSuffix') or ''
            cam_dict['clickThroughUrlSuffixProperties'] = {
                'overrideInheritedSuffix': True,
                'clickThroughUrlSuffix': merge_click_suffix(
                    inherited, self.clickThroughUrlSuffix)}
        return cam_dict

    def get_landing_page_id(self, api):
        if not self.defaultLandingPage:
            logging.warning(
                '{} has no defaultLandingPage; cannot resolve a '
                'landing page id. Campaign will be skipped.'.format(
                    self.name))
            return
        lp = LandingPage({'name': self.defaultLandingPage,
                          'advertiserId': self.advertiserId,
                          'url': self.defaultLandingPage}, api=api)
        self.defaultLandingPageId = lp.id

    def get_id(self, api):
        if not api.cam_dict:
            api.set_id_dict('campaign')
        campaign_id = api.get_id(api.cam_dict, self.name)
        return campaign_id

    def set_id(self, api):
        campaign_id = self.get_id(api)
        if campaign_id:
            self.id = campaign_id[0]

    def check_exists(self, api):
        ad_exists = False
        self.set_id(api)
        if self.id:
            logging.warning('{} already in account.  '
                            'This was not uploaded.'.format(self.name))
            ad_exists = True
        return ad_exists


class LandingPage(object):
    __slots__ = ['name', 'id', 'url', 'advertiserId', 'upload_dict', 'api']

    def __init__(self, lp_dict, api=None):
        self.id = None
        for k in lp_dict:
            setattr(self, k, lp_dict[k])
        self.api = api
        self.upload_dict = self.create_lp_dict()
        if self.api:
            self.get_landing_page_id(self.api)

    def create_lp_dict(self):
        lp_dict = {
            'name': '{}'.format(self.name),
            'url': '{}'.format(self.url),
            'advertiserId': '{}'.format(self.advertiserId)
        }
        return lp_dict

    def get_landing_page_id(self, api):
        if not self.name or not self.url:
            logging.warning(
                'Landing page is missing name or url '
                '(name={!r}, url={!r}); cannot look up or create.'.format(
                    self.name, self.url))
            return
        if not api.lp_dict:
            api.set_id_dict('landing_page')
        lp_ids = api.get_id(api.lp_dict, self.name,
                            parent_id=self.advertiserId, match_name='url')
        if lp_ids:
            self.id = lp_ids[0]
        else:
            logging.info('Landing page does not exist. Uploading')
            self.upload(api)

    def upload(self, api):
        logging.info('Uploading landing page with {}'.format(self.upload_dict))
        r = api.create_entity(self, entity_name='advertiserLandingPages')
        resp = r.json()
        if 'id' in resp:
            self.id = resp['id']
        else:
            logging.warning(
                'Landing page upload did not return an id for '
                '{!r}. DCM response: {}'.format(self.name, resp))


class PlacementUpload(object):
    file_name = 'adset_upload.xlsx'
    name = 'name'
    campaignId = 'campaignId'
    campaign = 'campaign'
    compatibility = 'compatibility'
    site = 'site'
    siteId = 'siteId'
    size = 'size'
    paymentSource = 'paymentSource'
    tagFormats = 'tagFormats'
    startDate = 'startDate'
    endDate = 'endDate'
    pricingType = 'pricingType'
    pricingPeriods = 'pricingPeriods'
    testingStartDate = 'testingStartDate'
    width = 'width'
    height = 'height'
    snapshot_cols = [site, startDate, endDate, pricingType, compatibility,
                     pricingPeriods, testingStartDate]

    @staticmethod
    def settings_from_live(fields):
        """The live placement's compatibility, payment source and tag
        formats as level-file cells; site, size and pricing are each
        placement's own."""
        pu = PlacementUpload
        return utl.live_settings({
            pu.compatibility: fields.get('compatibility'),
            pu.paymentSource: fields.get('paymentSource'),
            pu.tagFormats: utl.join_list(fields.get('tagFormats'))})

    @staticmethod
    def urls_from_live(fields):
        """The live placement's site id and size, for reference only."""
        size = fields.get('size') or {}
        return utl.live_settings({
            'site_id': fields.get('siteId'),
            'size': (f"{size.get('width')}x{size.get('height')}"
                     if size.get('width') is not None else None)})

    def __init__(self, config_file=None):
        self.config_file = config_file
        self.config = None
        if self.config_file:
            self.load_config(self.config_file)

    def load_config(self, config_file=''):
        if not config_file:
            config_file = self.file_name
        file_name = os.path.join(config_path, config_file)
        if not os.path.exists(file_name):
            msg = 'Could not set config, {} does not exist'.format(file_name)
            logging.warning(msg)
            return False
        df = utl.read_excel(file_name)
        df = df.dropna(subset=[self.name])
        df = df.fillna('')
        df = self.format_size(df)
        df = utl.data_to_type(df, date_col=[self.startDate, self.endDate])
        for col in [self.startDate, self.endDate]:
            df[col] = df[col].dt.strftime('%Y-%m-%d')
        self.config = df.to_dict(orient='index')
        return True

    def format_size(self, df):
        if self.size not in df.columns:
            df[self.size] = '1'
        df[self.size] = df[self.size].str.split('x')
        df[self.size] = df[self.size].apply(
            lambda x: ['1', '1'] if len(x) == 1 else x)
        df[self.width] = df[self.size].apply(lambda x: x[0])
        df[self.height] = df[self.size].apply(lambda x: x[1])
        return df

    def set_placement(self, placement_id, api=None):
        placement = Placement(self.config[placement_id], api=api)
        return placement

    def upload_all_placements(self, api):
        total_placements = str(len(self.config))
        results = []
        for idx, p_id in enumerate(self.config):
            logging.info('Uploading placement {} of {}.  '
                         'Placement Name: {}'.format(
                             idx + 1, total_placements,
                             self.config[p_id].get(self.name)))
            result = self.upload_row(api, p_id)
            result['pushed_values'] = utl.snapshot_values(
                self.config[p_id], self.snapshot_cols)
            results.append(result)
        logging.info('Pausing for 30s while campaigns finish uploading.')
        self.attach_placement_tags(api, results)
        return results

    def upload_row(self, api, placement_id):
        """One row's result, its cells checked before building the
        placement makes any missing site."""
        row = self.config[placement_id]
        try:
            placed_periods(row.get(self.pricingPeriods),
                           row.get(self.startDate), row.get(self.endDate))
            testing_start(row.get(self.testingStartDate))
        except ValueError as exc:
            return utl.fail_result(
                utl.new_result('Adset', row.get(self.name), 'DCM'), exc)
        return self.upload_placement(
            api, self.set_placement(placement_id, api))

    @staticmethod
    def attach_placement_tags(api, results):
        """Enrich each placement result with its DCM click tag.

        Tags are the artifact trafficking teams copy into other
        systems, so surface them on the run. Tags are fetched per
        campaign (the API filters by campaignId); a fetch failure is
        logged and skipped — tags are an enrichment, never block the
        run results.
        """
        campaign_ids = {r.get('parent_platform_id') for r in results
                        if r.get('parent_platform_id')}
        tags_by_placement = {}
        for campaign_id in campaign_ids:
            try:
                tag_dict = PlacementUpload.generate_dcm_tags(api, campaign_id)
            except Exception as e:
                logging.warning(
                    'Could not fetch DCM tags for campaign {}: {}'.format(
                        campaign_id, e))
                continue
            for placement_id, data in tag_dict.items():
                tags_by_placement[str(placement_id)] = data.get('clickTag')
        for r in results:
            tag = tags_by_placement.get(str(r.get('platform_id')))
            if tag:
                r['tag'] = tag
        return results

    @staticmethod
    def upload_placement(api, placement):
        result = {
            'source_name': placement.name,
            'object_level': 'Adset',
            'uploader_type': 'DCM',
            'platform_id': None,
            'parent_platform_id': (
                str(placement.campaignId)
                if placement.campaignId else None),
            'status': None,
            'error_code': None,
            'error_message': None,
        }
        if not placement.campaignId:
            result['status'] = 'skipped_dep_missing'
            result['error_message'] = (
                'Campaign {!r} not found in account'.format(
                    placement.campaign))
            return result
        if not placement.siteId:
            result['status'] = 'skipped_dep_missing'
            result['error_message'] = (
                'Site {!r} not found in DCM (or the site column is '
                'missing from the upload file)'.format(placement.site))
            return result
        if placement.check_exists(api):
            existing = api.get_id(api.place_dict, placement.name)
            if existing:
                result['platform_id'] = existing[0]
            result['status'] = 'skipped_exists'
            return result
        _populate_dcm_result(
            result,
            api.create_entity(placement, entity_name='placements'))
        return result

    @staticmethod
    def generate_dcm_tags(api, campaign_id):
        """
        Grabs tags for placements with the specified campaign_id.  Returns as
        a dictionary.

        :param api: instance of authenticated DcApi
        :param campaign_id: id of the campaign to pull placements for
        :return: api.tag_dict dictionary with tags and placement ids
        """
        api.set_id_dict(dcm_object='tags', filter_id=campaign_id)
        return api.tag_dict


class Placement(object):
    __slots__ = ['name', 'campaignId', 'compatibility', 'siteId', 'size',
                 'width', 'height', 'paymentSource', 'tagFormats', 'startDate',
                 'endDate', 'pricingType', 'pricingPeriods',
                 'testingStartDate', 'upload_dict', 'api', 'upload', 'site',
                 'campaign']

    def __init__(self, cam_dict, api=None, upload=True):
        # Default every slot — a column missing from the upload file
        # must produce a per-row failure, not an AttributeError that
        # kills the whole run.
        for attr in self.__slots__:
            setattr(self, attr, None)
        self.upload = upload
        for k in cam_dict:
            try:
                setattr(self, k, cam_dict[k])
            except AttributeError as e:
                logging.warning('AttributeError: {}'.format(e))
                continue
        self.api = api
        if self.api:
            self.get_site_id(self.api)
            self.get_campaign_id(self.api)
        if self.upload:
            self.upload_dict = self.create_p_dict()

    def create_p_dict(self):
        if self.campaignId:
            cid = int(self.campaignId)
        else:
            logging.warning('{} needs campaignId'.format(self.name))
            cid = ''
        if not self.compatibility:
            self.compatibility = 'DISPLAY'
        p_dict = {
            'name': '{}'.format(self.name),
            'campaignId': cid,
            'compatibility': '{}'.format(self.compatibility),
            'siteId': '{}'.format(self.siteId),
            'size': {
                'height': '{}'.format(self.height),
                'width': '{}'.format(self.width)
            },
            'paymentSource': '{}'.format(self.paymentSource),
            'tagFormats': (utl.split_list(self.tagFormats)
                           or [DEFAULT_TAG_FORMAT]),
            'pricingSchedule': self.pricing_schedule(),
        }
        return p_dict

    def pricing_schedule(self):
        """The placement's ``pricingSchedule``: its dates, pricing type
        (CPM when blank), any periods and a testing start date when the
        row names one; never ``flighted``."""
        schedule = {
            'startDate': f'{self.startDate}', 'endDate': f'{self.endDate}',
            'pricingType': (str(self.pricingType or '').strip()
                            or DEFAULT_PRICING_TYPE)}
        if periods := placed_periods(self.pricingPeriods, self.startDate,
                                     self.endDate):
            schedule['pricingPeriods'] = periods
        if testing := testing_start(self.testingStartDate):
            schedule['testingStartDate'] = testing
        return schedule

    def get_site_id(self, api):
        if not self.site:
            logging.warning('{} has no site; cannot resolve a site '
                            'id.'.format(self.name))
            return
        site = Site({'name': '{}'.format(self.site)}, api=api)
        self.siteId = site.id

    def check_exists(self, api):
        if not self.campaignId:
            logging.warning(
                'Placement {!r} has no campaignId (campaign {!r} '
                'was not found in account); skipping existence '
                'check and upload.'.format(self.name, self.campaign))
            return True
        campaign_lookup(api, 'placement', self.campaignId)
        pid = api.get_id(api.place_dict, self.name)
        if pid:
            logging.warning('{} already in account.  '
                            'This was not uploaded.'.format(self.name))
            return True
        return False

    def get_campaign_id(self, api):
        campaign = Campaign({'name': self.campaign}, upload=False)
        campaign.set_id(api)
        if campaign.id is None:
            logging.warning(
                'Campaign {!r} not found for placement {!r}; '
                'placement will be skipped.'.format(
                    self.campaign, self.name))
        self.campaignId = campaign.id


def _directory_url_key(url):
    """``url`` without its scheme or trailing slashes, lowercased: CM360
    treats URLs differing only there as one directory site (10512)."""
    return re.sub(r'^https?:', '', str(url or '').lower()).rstrip('/')


class DirectorySite(object):
    __slots__ = ['name', 'id', 'api', 'upload_dict', 'url']

    def __init__(self, lp_dict, api=None):
        self.id = None
        for k in lp_dict:
            setattr(self, k, lp_dict[k])
        self.url = ''
        self.api = api
        self.upload_dict = self.create_site_dict()
        if self.api:
            self.get_landing_page_id(self.api)

    def create_site_dict(self):
        url = self.name.lower().replace(' ', '')
        self.url = """https://www.{}.com""".format(url)
        site_dict = {
            'name': '{}'.format(self.name),
            'url': self.url
        }
        return site_dict

    def get_landing_page_id(self, api):
        api.set_id_dict('directorySites',
                        filter_id=self.url.replace('https:', ''))
        key = _directory_url_key(self.url)
        site_ids = [k for k, v in api.directory_site_dict.items()
                    if _directory_url_key(v.get('url')) == key]
        if site_ids:
            self.id = site_ids[0]
        else:
            logging.info('Directory site does not exist. Uploading')
            self.upload(api)

    def upload(self, api):
        logging.info('Uploading directory site {}'.format(self.upload_dict))
        r = api.create_entity(self, entity_name='directorySites')
        self.id = r.json().get('id')


class Site(object):
    __slots__ = ['name', 'id', 'api', 'upload_dict']

    def __init__(self, lp_dict, api=None):
        self.id = None
        for k in lp_dict:
            setattr(self, k, lp_dict[k])
        self.api = api
        self.upload_dict = self.create_site_dict()
        if self.api:
            self.get_landing_page_id(self.api)

    def create_site_dict(self):
        site_dict = {
            'name': '{}'.format(self.name),
        }
        return site_dict

    def get_landing_page_id(self, api):
        if not api.site_dict:
            api.set_id_dict('site')
        site_ids = api.get_id(api.site_dict, self.name)
        if site_ids:
            self.id = site_ids[0]
        else:
            logging.info('Site does not exist. Uploading')
            self.upload(api)

    def upload(self, api):
        logging.info('Uploading site with {}'.format(self.upload_dict))
        ds = DirectorySite(self.upload_dict, self.api)
        if not ds.id:
            logging.warning('No directory site for {}; the site was not '
                            'created.'.format(self.name))
            return
        self.upload_dict['directorySiteId'] = ds.id
        r = api.create_entity(self, entity_name='sites')
        resp = r.json()
        self.id = resp.get('id')
        if self.id:
            api.site_dict[self.id] = {'parent': resp.get('accountId'),
                                      'name': self.name}


class AdUpload(object):
    file_name = 'ad_upload.xlsx'
    name = 'name'
    campaign = 'campaign'
    placement = 'placement'
    creative = 'creative'
    active = 'active'
    type = 'type'
    startTime = 'startTime'
    endTime = 'endTime'
    clickThroughUrl = 'clickThroughUrl'
    # Relation-picker keys (DCM API field names).
    campaignId = 'campaignId'
    creativeRotation = 'creativeRotation'
    deliverySchedule = 'deliverySchedule'
    placementAssignments = 'placementAssignments'
    snapshot_cols = [active, type, startTime, endTime, creative]

    @staticmethod
    def settings_from_live(fields):
        """The live ad's type as a level-file cell; creative,
        placements, click-through and status are each ad's own."""
        return utl.live_settings({AdUpload.type: fields.get('type')})

    @staticmethod
    def urls_from_live(fields):
        """The live ad's custom click-through, its own (a click tracker)
        or its first creative's, read for reference, never copied."""
        own = utl.dig(fields, 'clickThroughUrl.customClickThroughUrl')
        assigned = utl.dig(
            fields, 'creativeRotation.creativeAssignments.0.clickThroughUrl'
                    '.customClickThroughUrl')
        return utl.live_settings({'click_through': own or assigned})

    def __init__(self, config_file=None):
        self.config_file = config_file
        self.config = None
        if self.config_file:
            self.load_config(self.config_file)

    def load_config(self, config_file=''):
        if not config_file:
            config_file = self.file_name
        file_name = os.path.join(config_path, config_file)
        if not os.path.exists(file_name):
            logging.warning(f'Ad config missing: {file_name}')
            return False
        df = utl.read_excel(file_name)
        df = df.dropna(subset=[self.name]).fillna('')
        for col in [self.startTime, self.endTime]:
            df[col] = [ad_time(value, end=col == self.endTime)
                       for value in df[col]]
        self.config = df.to_dict(orient='index')
        return True

    def set_ad(self, ad_id, api=None):
        return Ad(self.config[ad_id], api=api)

    def _advertiser_id_for_ads(self, api):
        """advertiserId from the first resolvable campaign among this
        run's ads — ``cam_dict`` rows carry it as the parent field."""
        if not api.cam_dict:
            api.set_id_dict(dcm_object='campaign')
        for a_id in self.config:
            cam_name = self.config[a_id].get(self.campaign)
            found = api.get_id(api.cam_dict, cam_name)
            if found:
                return campaign_advertiser_id(api, found[0])
        return None

    def upload_all_creatives(self, api):
        """Upload local creative files referenced by the ads' creative
        column (asset -> DISPLAY creative) before ad creation. Creative
        names without a matching local file resolve on-platform by name
        as before. Mirrors ``awapi.AdUpload.upload_all_creatives``."""
        cu = CreativeUpload()
        if not self.config:
            return cu
        names = {name for row in self.config.values()
                 for name in creative_names(row.get(self.creative))}
        local = [n for n in names
                 if os.path.isfile(os.path.join(cu.creative_path, n))]
        if not local:
            return cu
        cu.advertiser_id = self._advertiser_id_for_ads(api)
        cu.upload_all(api, local)
        return cu

    def upload_all_ads(self, api):
        if not self.config:
            return []
        cu = self.upload_all_creatives(api)
        total = len(self.config)
        results = []
        for idx, a_id in enumerate(self.config):
            ad = self.set_ad(a_id, api)
            if not ad.creativeIds and ad.creative:
                # Fresh creatives miss the campaign-scoped listing.
                ad.resolve_creatives(api, cu)
                if ad.creativeIds:
                    ad.upload_dict = ad.create_ad_dict()
            if (not ad.creativeId and not ad.is_tracking()
                    and ad.campaignId and ad.placementIds
                    and ad.placements_all_tracking(api)):
                logging.info(
                    'Creative %r not found and all placements are '
                    '1x1/tracking - creating %r as tracking ad.',
                    ad.creative, ad.name)
                ad.convert_to_tracking()
            logging.info(
                f'Uploading ad {idx + 1} of {total}. Ad Name: {ad.name}')
            result = self.upload_ad(api, ad)
            result['pushed_values'] = utl.snapshot_values(
                self.config[a_id], self.snapshot_cols)
            results.append(result)
        return results

    @staticmethod
    def upload_ad(api, ad):
        result = {
            'source_name': ad.name,
            'object_level': 'Ad',
            'uploader_type': 'DCM',
            'platform_id': None,
            'parent_platform_id': (
                str(ad.campaignId) if ad.campaignId else None),
            'status': None,
            'error_code': None,
            'error_message': None,
        }
        if not ad.campaignId:
            result['status'] = 'skipped_dep_missing'
            result['error_message'] = (
                f'Campaign {ad.campaign!r} not found in account')
            return result
        if not ad.placementIds:
            result['status'] = 'skipped_dep_missing'
            result['error_message'] = (
                f'No placements resolved for {ad.name!r}')
            return result
        if not ad.creativeId and not ad.is_tracking():
            result['status'] = 'skipped_dep_missing'
            result['error_message'] = (
                f'Creative {ad.creative!r} not found in advertiser '
                f'and placements are not 1x1/tracking, so no tracking '
                f'ad was auto-created')
            return result
        if ad.check_exists(api):
            existing = api.get_id(api.ad_dict, ad.name)
            if existing:
                result['platform_id'] = existing[0]
            result['status'] = 'skipped_exists'
            return result
        names = creative_names(ad.creative)
        if ad.is_tracking() and names and not ad.creativeId:
            ad.creativeId = tracking_creative_id(
                api, ad.campaignId, names[0])
            ad.upload_dict = ad.create_ad_dict()
        _populate_dcm_result(
            result, api.create_entity(ad, entity_name='ads'))
        if (result['status'] == 'created' and ad.is_tracking()
                and not ad.creativeId):
            result['error_message'] = (
                'Created as tracking ad (no creative needed)')
        return result


class Ad(object):
    __slots__ = ['name', 'campaign', 'campaignId', 'placement',
                 'placementId', 'placementIds', 'creative', 'creativeIds',
                 'active', 'type', 'startTime', 'endTime', 'upload_dict',
                 'api', 'upload', 'clickThroughUrl']

    def __init__(self, row_dict, api=None, upload=True):
        self.name = None
        self.campaign = None
        self.campaignId = None
        self.placement = None
        self.placementId = None
        self.placementIds = []
        self.creative = None
        self.creativeIds = []
        self.active = True
        self.type = 'AD_SERVING_STANDARD_AD'
        self.startTime = None
        self.endTime = None
        self.clickThroughUrl = None
        self.upload = upload
        for k in row_dict:
            try:
                setattr(self, k, row_dict[k])
            except AttributeError as e:
                logging.warning('AttributeError: {}'.format(e))
                continue
        self.api = api
        if self.api:
            self.resolve_ids(self.api)
        if self.upload:
            self.upload_dict = self.create_ad_dict()

    def resolve_ids(self, api):
        if self.campaign:
            cam = Campaign({'name': self.campaign}, upload=False)
            cam.set_id(api)
            self.campaignId = cam.id
        if not self.campaignId:
            return
        campaign_lookup(api, 'placement', self.campaignId)
        # DCM convention: the ad is named after its placement.
        placement_names = [
            p.strip() for p in str(self.placement or self.name or '')
            .split('|') if p.strip()]
        self.placementIds = []
        for pname in placement_names:
            pid = api.get_id(api.place_dict, pname)
            if pid:
                self.placementIds.append(pid[0])
        if not self.placementIds and self.placementId:
            for p in str(self.placementId).split('|'):
                p = p.strip()
                if not p:
                    continue
                try:
                    self.placementIds.append(int(float(p)))
                except ValueError:
                    logging.warning(
                        f'{self.name}: bad placementId {p!r}')
        campaign_lookup(api, 'creative', self.campaignId)
        self.resolve_creatives(api)

    @property
    def creativeId(self):
        """The first creative's id; setting it leaves that one alone."""
        return self.creativeIds[0] if self.creativeIds else None

    @creativeId.setter
    def creativeId(self, value):
        self.creativeIds = [value] if value else []

    def resolve_creatives(self, api, store=None):
        """Set the ids of every creative the cell names, from the
        campaign's listing or ``store``; all or none."""
        ids = []
        for name in creative_names(self.creative):
            listed = api.get_id(api.creative_dict, name)
            found = listed[0] if listed else store and store.get_id(name)
            if not found:
                return
            ids.append(found)
        if ids:
            self.creativeIds = ids

    def is_tracking(self):
        return str(self.type) == TRACKING_AD_TYPE

    @staticmethod
    def _placement_is_tracking(place):
        """A placement record is tracking-eligible when it is 1x1 or
        every tagFormat is a tracking format. Missing both signals
        (stale place_dict from an old fetch) -> not eligible."""
        size = place.get('size') or {}
        try:
            if (int(size.get('width', 0)) == 1
                    and int(size.get('height', 0)) == 1):
                return True
        except (TypeError, ValueError):
            pass
        tag_formats = place.get('tagFormats') or []
        return bool(tag_formats) and all(
            str(f).startswith('PLACEMENT_TAG_TRACKING')
            for f in tag_formats)

    def placements_all_tracking(self, api):
        if not self.placementIds:
            return False
        return all(self._placement_is_tracking(
            api.place_dict.get(pid) or {}) for pid in self.placementIds)

    def convert_to_tracking(self):
        self.type = TRACKING_AD_TYPE
        self.upload_dict = self.create_ad_dict()

    def click_through_url(self):
        """The ad's ClickThroughUrl object. A custom URL requires
        defaultLandingPage false with landingPageId left unset;
        blank inherits the campaign's default landing page, which is
        the shape every ad used before this column existed.

        An ad with no creative gets no per-ad URL: the API carries a
        top-level clickThroughUrl only for AD_SERVING_CLICK_TRACKER,
        and creativeRotation is the sole carrier for the ad types
        this uploader creates."""
        url = str(self.clickThroughUrl or '').strip()
        if not url:
            return {'defaultLandingPage': True}
        return {'defaultLandingPage': False,
                'customClickThroughUrl': url}

    def create_ad_dict(self):
        if not (self.campaignId and self.placementIds):
            return {}
        if not self.creativeId and not self.is_tracking():
            return {}
        ad_dict = {
            'name': str(self.name),
            'campaignId': int(self.campaignId),
            'active': bool(self.active),
            'type': str(self.type),
            'placementAssignments': [
                {'placementId': int(pid), 'active': True}
                for pid in self.placementIds],
        }
        assigned = (self.creativeIds[:1] if self.is_tracking()
                    else self.creativeIds)
        if assigned:
            ad_dict['creativeRotation'] = {
                'creativeAssignments': [{
                    'creativeId': int(creative_id),
                    'active': True,
                    'clickThroughUrl': self.click_through_url(),
                } for creative_id in assigned],
            }
        if self.startTime:
            ad_dict['startTime'] = utl.start_not_past(str(self.startTime))
        if self.endTime:
            ad_dict['endTime'] = str(self.endTime)
        return ad_dict

    def check_exists(self, api):
        if not self.campaignId:
            return True
        campaign_lookup(api, 'ad', self.campaignId)
        aid = api.get_id(api.ad_dict, self.name)
        if aid:
            logging.warning(
                f'{self.name} already in account. Not uploaded.')
            return True
        return False


class Creative(object):
    """Resolve a DCM creative by name. Uploading new creatives
    via the multipart asset chain is a follow-up."""
    __slots__ = ['name', 'campaignId', 'advertiserId', 'id', 'api']

    def __init__(self, cre_dict, api=None):
        self.name = None
        self.campaignId = None
        self.advertiserId = None
        self.id = None
        for k in cre_dict:
            try:
                setattr(self, k, cre_dict[k])
            except AttributeError as e:
                logging.warning('AttributeError: {}'.format(e))
                continue
        self.api = api
        if self.api:
            self.set_id(self.api)

    def set_id(self, api):
        campaign_lookup(api, 'creative', self.campaignId)
        if not self.name:
            return
        cid = api.get_id(api.creative_dict, self.name)
        if cid:
            self.id = cid[0]


class Asset(object):
    """Creative-asset identifier wrapper — the metadata part of the
    multipart upload in ``DcApi.upload_creative``."""
    name = 'name'
    type = 'asset_type'

    def __init__(self, name, asset_type):
        self.name = name
        self.asset_type = asset_type
        self.upload_dict = self.create_upload_dict()

    def create_upload_dict(self):
        return {'assetIdentifier': {'name': self.name,
                                    'type': self.asset_type}}

    def upload(self, api):
        logging.info(f'Uploading asset with {self.upload_dict}')
        r = api.create_entity(self, entity_name='creativeAssets')
        body = r.json() if r is not None else {}
        if isinstance(body, dict) and 'id' in body:
            self.id = body['id']


class CreativeUpload(utl.BaseCreativeStore):
    """DCM creative store: filename -> inserted CREATIVE id (plus the
    asset name) in ``dcm_creative_ids.csv``, resolved for ad creation.
    Per-file upload lives on ``DcApi.upload_creative`` (asset ->
    DISPLAY creative); this class is the shared find-new / persist
    bookkeeping only.
    """
    id_cols = ('id', 'asset_name')

    def __init__(self, id_file_name='dcm_creative_ids.csv',
                 creative_path='creative/', advertiser_id=None):
        self.advertiser_id = advertiser_id
        super().__init__(id_file_name, creative_path)

    def _upload_one(self, api, file_path):
        return api.upload_creative(
            file_path, advertiser_id=self.advertiser_id)


# Spreadsheet columns mapped to CM360 PATCH fields.
UPDATE_COLUMN_FIELDS = {
    'Campaign': {
        CampaignUpload.name: 'name',
        CampaignUpload.sd: 'startDate',
        CampaignUpload.ed: 'endDate',
    },
    'Adset': {
        PlacementUpload.name: 'name',
        PlacementUpload.startDate: 'startDate',
        PlacementUpload.endDate: 'endDate',
        PlacementUpload.pricingPeriods: 'pricingPeriods',
        PlacementUpload.testingStartDate: 'testingStartDate',
    },
    'Ad': {
        AdUpload.name: 'name', AdUpload.startTime: 'startTime',
        AdUpload.endTime: 'endTime',
    },
}

LIVE_UPLOADS = {'Campaign': CampaignUpload, 'Adset': PlacementUpload,
                'Ad': AdUpload}

DATE_UPDATE_COLS = frozenset((
    CampaignUpload.sd, CampaignUpload.ed,
    PlacementUpload.startDate, PlacementUpload.endDate,
    PlacementUpload.testingStartDate))
