import os
import sys
import copy
import tempfile
import time
import json
import pytz
import logging
import itertools
import numpy as np
import pandas as pd
import requests
import datetime as dt
import decimal
import upload.utils as utl
from facebook_business.adobjects.ad import Ad
from facebook_business.api import FacebookAdsApi
from facebook_business.adobjects.adset import AdSet
from facebook_business.adobjects.adimage import AdImage
from facebook_business.adobjects.advideo import AdVideo
from facebook_business.adobjects.campaign import Campaign
from facebook_business.adobjects.adaccount import AdAccount
from facebook_business.adobjects.targeting import Targeting
from facebook_business.adobjects.user import User
from facebook_business.adobjects.adcreative import AdCreative
from facebook_business.exceptions import FacebookRequestError
from facebook_business.adobjects.customaudience import CustomAudience
from facebook_business.adobjects.savedaudience import SavedAudience
from facebook_business.adobjects.targetingsearch import TargetingSearch
from facebook_business.adobjects.adcreativelinkdata import AdCreativeLinkData
from facebook_business.adobjects.adcreativeobjectstoryspec \
    import AdCreativeObjectStorySpec
from facebook_business.adobjects.adcreativevideodata \
    import AdCreativeVideoData

fb_path = 'fb'
config_path = os.path.join(utl.config_file_path, fb_path)
log = logging.getLogger()
CANDIDATE_DETAIL = ('audience_size_lower_bound',
                    'audience_size_upper_bound', 'path')
MEDIA_NAME_BATCH = 50


def _multi_advertiser_status(value):
    """Keep legacy and blank cells opted out; require an explicit opt-in."""
    status = str(value).strip().upper()
    if status in ('', 'NAN', 'NONE', '<NA>'):
        return 'OPT_OUT'
    if status not in ('OPT_OUT', 'OPT_IN'):
        raise ValueError(
            'Multi-advertiser ads must be Off (OPT_OUT) or On (OPT_IN).')
    return status


def _existing_ad(ads, name, parent):
    return next((ad for ad in ads
                 if ad['name'] == name and ad['campaign_id'] == parent[1]
                 and ad['adset_id'] == parent[0]), None)


LOCATION_KEYS = {'city': 'cities', 'region': 'regions', 'zip': 'zips',
                 'geo_market': 'geo_markets', 'custom': 'custom_locations'}
LOCATION_EXCLUDE = 'exclude-'
LOCATION_UNITS = {'mi': 'mile', 'km': 'kilometer'}
LOCATION_UNIT_CELLS = {unit: short for short, unit in LOCATION_UNITS.items()}
LOCATION_RADIUS_KINDS = ('city', 'custom')
LOCATION_FORMAT = (
    'Write locations as type::key, separated by |, for example '
    'city::2420379~25mi|region::3847|zip::US:94107|geo_market::DMA:807'
    '|custom::37.77;-122.41~10mi|exclude-city::2490299.')
CAMPAIGN_BUDGET = 'campaign'
CAMPAIGN_HOLDS_BUDGET = (
    "This ad set spends its campaign's budget. Change Campaign Budget "
    'on the Campaign tab instead.')
DYNAMIC_FORMAT = 'DYNAMIC'
DYNAMIC_ADSET = 'TRUE'
BODY_SEPARATOR = '||'
FEED_FORMATS = {(True, False): 'SINGLE_IMAGE', (False, True): 'SINGLE_VIDEO',
                (True, True): 'AUTOMATIC_FORMAT'}
COPY_NOT_EDITABLE = (
    "This ad's text is set by its post, as dynamic creative options or "
    'per placement on Meta. Edit it in Ads Manager.')
AUTOMATIC_FORMAT = FEED_FORMATS[(True, True)]
PLACEMENT_FORMAT = 'PLACEMENT'
PLACEMENT_AUTOMATIC = 'PLACEMENT_AUTOMATIC'
PLACEMENT_DEFAULT = 'default'
PLACEMENT_LABELS = {'images': 'image_label', 'videos': 'video_label',
                    'bodies': 'body_label', 'titles': 'title_label',
                    'link_urls': 'link_url_label'}
PLACEMENT_CELL_FORMAT = (
    'Write where each file shows as platform::position,position with ; '
    'between platforms and | between files, in the files\' order, for '
    'example facebook::story;instagram::story,reels|default.')
PLACEMENT_COUNT = (
    'A By placement ad needs two or more files and one placements entry '
    f'for each: this ad has {{files}} and {{placements}}. '
    f'{PLACEMENT_CELL_FORMAT}')
PLACEMENT_TEXTS = (
    'A By placement ad takes one {column} for every placement or one for '
    'each file: this ad has {found} for {files} files.')
LOCATION_TYPES = 'location_types'


def is_dynamic(value):
    """Whether a creative format cell says dynamic creative."""
    return utl.cell_text(value).upper() == DYNAMIC_FORMAT


def is_by_placement(value):
    """Whether a creative format cell says each file has its placements."""
    return utl.cell_text(value).upper() in (PLACEMENT_FORMAT,
                                            PLACEMENT_AUTOMATIC)


def builds_feed(value):
    """Whether a creative format cell's ad goes out as an asset feed,
    its media in the feed rather than the story."""
    return is_dynamic(value) or is_by_placement(value)


def holds_dynamic(value):
    """Whether an ad set's dynamic creative cell says it is one."""
    return utl.cell_text(value).upper() == DYNAMIC_ADSET


def dynamic_adset_cell(value):
    """An ad set's dynamic creative cell as written, ``TRUE`` or ''."""
    return DYNAMIC_ADSET if holds_dynamic(value) else ''


def dynamic_bodies(cell):
    """A dynamic ad's primary text options, split on ``||`` since a
    single ``|`` may sit inside one text."""
    parts = map(str.strip, utl.cell_text(cell).split(BODY_SEPARATOR))
    return [part for part in parts if part]


def dynamic_options(column, cell):
    """The options one cell of a dynamic creative ad lists."""
    if column == AdUpload.body:
        return dynamic_bodies(cell)
    return [part for part in utl.cell_text(cell).split('|') if part.strip()]


def _feed_texts(values):
    """Text options as Meta's asset feed lists them, blanks left out."""
    return [{'text': str(value).strip()} for value in values
            if str(value).strip()]


def asset_feed_spec(media, titles, body, descriptions, actions, display_url,
                    links):
    """A dynamic creative ad's ``asset_feed_spec``: every option it may
    show for Meta to mix, empty lists left out as Meta refuses them."""
    images, videos = media.get('images') or [], media.get('videos') or []
    shown = utl.cell_text(display_url)
    display = {'display_url': shown} if shown else {}
    urls = [{'website_url': str(link).strip(), **display}
            for link in links if str(link).strip()]
    feed = {'images': images, 'videos': videos,
            'bodies': _feed_texts(dynamic_bodies(body)),
            'titles': _feed_texts(titles),
            'descriptions': _feed_texts(descriptions), 'link_urls': urls,
            'call_to_action_types': utl.split_list(actions)}
    spec = {key: value for key, value in feed.items() if value}
    ad_format = FEED_FORMATS.get((bool(images), bool(videos)))
    if ad_format:
        spec['ad_formats'] = [ad_format]
    return spec


def parse_placements(cell):
    """One ``customization_spec`` per file from a By placement ad's
    ``platform::position,position;platform|default`` cell, ``{}`` for
    ``default``."""
    specs = []
    for entry in utl.cell_text(cell).split('|'):
        spec = {}
        if entry.strip().lower() != PLACEMENT_DEFAULT:
            for part in entry.split(';'):
                platform, _sep, positions = part.partition('::')
                platform = platform.strip()
                if not platform:
                    raise ValueError(
                        f'Placements entry {entry!r} names no platform. '
                        f'{PLACEMENT_CELL_FORMAT}')
                spec.setdefault('publisher_platforms', []).append(platform)
                positions = [name.strip() for name in positions.split(',')
                             if name.strip()]
                if positions:
                    spec[f'{platform}_positions'] = positions
        specs.append(spec)
    return specs


def placements_cell(specs):
    """The inverse of :func:`parse_placements`, for an ad's live rules."""
    entries = []
    for spec in specs:
        parts = [
            '::'.join(filter(None, [platform, ','.join(
                spec.get(f'{platform}_positions') or [])]))
            for platform in spec.get('publisher_platforms') or []]
        entries.append(';'.join(parts) or PLACEMENT_DEFAULT)
    return '|'.join(entries)


def _label_asset(feed, rules, number, kind, asset):
    """File ``asset`` under the feed's ``kind`` once, labelled for rule
    ``number``, and have the rule name that label."""
    name = f'placement_{kind}_{number}'
    held = next((have for have in feed.setdefault(kind, []) if asset == {
        key: value for key, value in have.items() if key != 'adlabels'}),
        None)
    if held is None:
        held = dict(asset, adlabels=[])
        feed[kind].append(held)
    held['adlabels'].append({'name': name})
    rules[number][PLACEMENT_LABELS[kind]] = {'name': name}


def _per_file(values, count, column):
    """``values`` as one per file: a lone value serves them all."""
    values = [str(value).strip() for value in values]
    if len(values) == 1:
        return values * count
    if len(values) != count:
        raise ValueError(PLACEMENT_TEXTS.format(
            column=column, found=len(values), files=count))
    return values


def _placement_asset(kind, value, display):
    """One text or link as the feed lists it, a link with the ad's
    display link."""
    if kind == 'link_urls':
        return {'website_url': value, **display}
    return {'text': value}


def placement_feed_spec(cards, titles, body, descriptions, actions,
                        display_url, links, placements, automatic=False):
    """A By placement ad's ``asset_feed_spec``, ``cards`` its files as
    ``(images or videos, asset)`` in the order of the ``placements``
    entries. A text or link shared by every placement goes out unlabelled.

    :raises ValueError: When the files, placements and texts do not pair
        up.
    """
    specs = parse_placements(placements)
    if len(specs) < 2 or len(specs) != len(cards):
        raise ValueError(PLACEMENT_COUNT.format(
            files=len(cards), placements=len(specs)))
    rules = [{'customization_spec': spec} for spec in specs]
    feed = {}
    for number, (kind, asset) in enumerate(cards):
        _label_asset(feed, rules, number, kind, asset)
    shown = utl.cell_text(display_url)
    display = {'display_url': shown} if shown else {}
    per_file = {
        'bodies': _per_file(utl.cell_text(body).split(BODY_SEPARATOR),
                            len(rules), AdUpload.body),
        'titles': _per_file(titles, len(rules), AdUpload.title),
        'link_urls': _per_file(links, len(rules), AdUpload.link)}
    for kind, values in per_file.items():
        if len(set(values)) == 1:
            feed[kind] = [_placement_asset(kind, value, display)
                          for value in values[:1] if value]
            continue
        for number, value in enumerate(values):
            if value:
                _label_asset(feed, rules, number, kind,
                             _placement_asset(kind, value, display))
    feed.update(descriptions=_feed_texts(descriptions),
                call_to_action_types=utl.split_list(actions))
    spec = {key: value for key, value in feed.items() if value}
    kinds = (bool(feed.get('images')), bool(feed.get('videos')))
    spec.update(
        ad_formats=[AUTOMATIC_FORMAT if automatic else FEED_FORMATS[kinds]],
        asset_customization_rules=rules, optimization_type=PLACEMENT_FORMAT)
    return spec


def _location_number(text, section):
    """A radius or coordinate as a number, whole when it is whole."""
    try:
        value = float(text)
    except ValueError:
        raise ValueError(
            f'Location {section!r} has {text!r} where a number belongs. '
            f'{LOCATION_FORMAT}')
    return int(value) if value.is_integer() else value


def _number_text(value):
    """A number as the locations cell spells it: no trailing ``.0``."""
    value = float(value)
    return str(int(value)) if value.is_integer() else repr(value)


def _location_entry(kind, value, section):
    """One locations value as Meta's targeting spec takes it: a key, or
    a custom location's coordinates, with any radius."""
    place, marker, radius = value.partition('~')
    if kind == 'custom':
        latitude, sep, longitude = place.partition(';')
        if not sep:
            raise ValueError(
                f'Location {section!r} needs latitude;longitude. '
                f'{LOCATION_FORMAT}')
        entry = {'latitude': _location_number(latitude, section),
                 'longitude': _location_number(longitude, section)}
    elif place:
        entry = {'key': place}
    else:
        raise ValueError(
            f'Location {section!r} names no place. {LOCATION_FORMAT}')
    if not marker:
        return entry
    unit = LOCATION_UNITS.get(radius[-2:])
    if kind not in LOCATION_RADIUS_KINDS or not unit:
        raise ValueError(
            f'Location {section!r} has a radius Meta cannot take: only a '
            f'city or a custom location has one, in mi or km. '
            f'{LOCATION_FORMAT}')
    entry.update(radius=_location_number(radius[:-2], section),
                 distance_unit=unit)
    return entry


def parse_locations(cell):
    """``(geo_locations, excluded_geo_locations)`` parts from an ad set's
    ``type::key,key|exclude-type::key`` locations cell."""
    included, excluded = {}, {}
    for section in utl.pipe_list(cell):
        kind, sep, values = section.partition('::')
        into = included
        if kind.startswith(LOCATION_EXCLUDE):
            kind, into = kind[len(LOCATION_EXCLUDE):], excluded
        key = LOCATION_KEYS.get(kind)
        if not (sep and key):
            raise ValueError(
                f'Location {section!r} is not a type the uploader knows. '
                f'{LOCATION_FORMAT}')
        into.setdefault(key, []).extend(
            _location_entry(kind, value.strip(), section)
            for value in values.split(','))
    return included, excluded


def _location_value(kind, entry):
    """One place as the locations cell spells it."""
    if kind == 'custom':
        value = (f"{_number_text(entry['latitude'])};"
                 f"{_number_text(entry['longitude'])}")
    else:
        value = str(entry['key'])
    if kind not in LOCATION_RADIUS_KINDS or not entry.get('radius'):
        return value
    unit = LOCATION_UNIT_CELLS.get(entry.get('distance_unit'), 'mi')
    return f"{value}~{_number_text(entry['radius'])}{unit}"


def locations_cell(included, excluded=None):
    """The locations cell for Meta's included and excluded
    ``geo_locations``, the inverse of :func:`parse_locations`."""
    tokens = []
    for prefix, geo in (('', included), (LOCATION_EXCLUDE, excluded)):
        for kind, key in LOCATION_KEYS.items():
            tokens += [f'{prefix}{kind}::{_location_value(kind, entry)}'
                       for entry in (geo or {}).get(key) or []]
    return utl.join_list(tokens)


def merge_locations(targeting, cell):
    """``targeting`` with the locations cell's places added."""
    fields = (Targeting.Field.geo_locations,
              Targeting.Field.excluded_geo_locations)
    for field, geo in zip(fields, parse_locations(cell)):
        for key, entries in geo.items():
            targeting.setdefault(field, {}).setdefault(key, []).extend(
                entries)
    return targeting


def merge_location_types(targeting, cell):
    """``targeting`` reaching the people the location types cell names
    (``home|recent``); a blank cell sends none, leaving Meta's default."""
    kinds = utl.pipe_list(cell)
    if kinds:
        targeting.setdefault(Targeting.Field.geo_locations, {})[
            LOCATION_TYPES] = kinds
    return targeting


class FbApi(object):
    saved_audience = 'savedaudience'
    custom_audience = 'customaudience'
    excluded_custom_audience = 'customaudience-exclude'
    interest_types = ('interest', 'interest-broad')
    interest_exclude = 'interest-exclude'
    narrow_suffix = '-narrow'
    interest_narrow = 'interest-narrow'
    behavior = 'behavior'
    detail_kinds = ('life_events', 'industries', 'income', 'family_statuses',
                    'work_positions', 'work_employers', 'education_majors',
                    'education_schools')
    group_keys = {'interest': 'interests', behavior: 'behaviors',
                  **dict(zip(detail_kinds, detail_kinds))}
    fb_position_names = [
        'feed', 'right_hand_column', 'marketplace', 'video_feeds',
        'story', 'search', 'instream_video', 'facebook_reels',
        'facebook_reels_overlay', 'profile_feed', 'notification']
    ig_position_names = [
        'stream', 'story', 'explore', 'explore_home', 'reels',
        'profile_feed', 'profile_reels', 'ig_search']
    ig_position_by_fb = {'feed': 'stream', 'facebook_reels': 'reels'}

    def __init__(self, config_file=None):
        self.config_file = config_file
        self.df = pd.DataFrame()
        self.config = None
        self.account = None
        self.campaign = None
        self.app_id = None
        self.app_secret = None
        self.access_token = None
        self.act_id = None
        self.config_list = []
        self.date_lists = None
        self.field_lists = None
        self._behavior_catalog = None
        self.adset_dict = None
        self.cam_dict = None
        self.ad_dict = None
        self.pixel = None
        if self.config_file:
            self.input_config(self.config_file)
        self.tz = self.timezone_check()

    def input_config(self, config_file):
        logging.info('Loading Facebook config file: ' + str(config_file))
        self.config_file = os.path.join(config_path, config_file)
        self.load_config()
        self.check_config()
        FacebookAdsApi.init(self.app_id, self.app_secret, self.access_token)
        self.account = AdAccount(self.config['act_id'])

    def load_config(self):
        try:
            with open(self.config_file, 'r') as f:
                self.config = json.load(f)
        except IOError:
            logging.error(self.config_file + ' not found.  Aborting.')
            sys.exit(0)
        self.app_id = self.config['app_id']
        self.app_secret = self.config['app_secret']
        self.access_token = self.config['access_token']
        self.act_id = self.config['act_id']
        self.config_list = [self.app_id, self.app_secret, self.access_token,
                            self.act_id]

    def check_config(self):
        for item in self.config_list:
            if item == '':
                logging.warning(item + 'not in FB config file.  Aborting.')
                sys.exit(0)

    @staticmethod
    def timezone_check():
        now = dt.datetime.now(pytz.timezone('America/Los_Angeles'))
        time_zone = now.tzname()
        return time_zone

    def has_account(self):
        """Return True if a usable ad-account id is configured."""
        act_id = str(self.act_id or '').replace('act_', '').strip()
        return bool(self.account and act_id)

    def probe_account(self):
        """(ok, message) — cheapest authenticated account read, for
        the live pre-flight checks."""
        try:
            if not self.has_account():
                return False, 'No ad-account id configured.'
            self.account.api_get(fields=['id'])
            return True, ''
        except FacebookRequestError as e:
            return False, str(e.api_error_message())
        except Exception as e:
            return False, str(e)

    fb_objects_by_level = {'Campaign': Campaign, 'Adset': AdSet, 'Ad': Ad}

    def update_statuses(self, object_level, platform_ids, activate=True):
        """Set ACTIVE/PAUSED on existing objects by platform id.
        Returns one dict per id: {'platform_id', 'status'
        ('updated'|'failed'), 'error_code', 'error_message'}."""
        fb_object = self.fb_objects_by_level.get(object_level)
        status = 'ACTIVE' if activate else 'PAUSED'
        results = []
        for pid in platform_ids:
            result = utl.new_update_result(pid)
            if not fb_object:
                results.append(utl.fail_result(
                    result, f'Unknown Facebook level: {object_level}'))
                continue
            try:
                fb_object(str(pid)).api_update(params={'status': status})
            except FacebookRequestError as e:
                utl.fail_result(result, utl.fb_error_detail(e, str(pid)),
                                e.api_error_code())
            except Exception as e:
                utl.fail_result(result, e)
            results.append(result)
        return results

    def update_object(self, object_level, platform_id, changes,
                      context=None):
        """Push whitelisted field edits to one existing object.

        ``changes`` is ``{spreadsheet_column: new_value}`` in row
        (spreadsheet) space — the same vocabulary the upload files and
        ``pushed_values`` snapshots carry; this method applies the
        create path's platform transforms (cent scaling, tz-suffixed
        datetimes, budget_type-routed budget field). All of an
        object's edits ride ONE ``api_update`` call, so a partial
        push can't happen. ``context`` is the object's current file
        row, consulted for routing values that aren't themselves
        updatable (``adset_budget_type``).

        :param object_level: 'Campaign' | 'Adset' | 'Ad'.
        :param platform_id: The platform id to update.
        :param changes: ``{spreadsheet_column: new_value}``.
        :param context: Optional current file row dict.
        :returns: ``{'platform_id', 'status' ('updated'|'failed'),
            'error_code', 'error_message'}``.
        """
        result = utl.new_update_result(platform_id)
        try:
            fb_object, params = self.update_params(
                object_level, changes, context)
            text = {col: value for col, value in changes.items()
                    if col in AD_COPY_UPDATE_COLS}
            if object_level == 'Ad' and text:
                params[Ad.Field.creative] = {
                    'creative_id': self.copy_creative(platform_id, text)}
            fb_object(str(platform_id)).api_update(params=params)
        except FacebookRequestError as e:
            utl.fail_result(result, utl.fb_error_detail(e, str(platform_id)),
                            e.api_error_code())
        except Exception as e:
            utl.fail_result(result, e)
        return result

    def update_params(self, object_level, changes, context=None):
        """The whole ``api_update`` payload for one object, built
        before any call is made so a rejected edit can't leave a
        partial push behind.

        :param object_level: 'Campaign' | 'Adset' | 'Ad'.
        :param changes: ``{spreadsheet_column: new_value}``.
        :param context: Optional current file row dict.
        :returns: ``(fb_object_class, params)``.
        :raises ValueError: On an unsupported level, a column outside
            the update whitelist, an untransformable value, or no
            changes at all.
        """
        fb_object = self.fb_objects_by_level.get(object_level)
        fields = UPDATE_COLUMN_FIELDS.get(object_level)
        if not fb_object or not fields:
            raise ValueError(
                'No update support for Facebook level: {}'.format(
                    object_level))
        params = {}
        for col, value in (changes or {}).items():
            if col not in fields:
                raise ValueError(
                    'Column not updatable: {}'.format(col))
            if object_level == 'Adset' and col in TARGETING_UPDATE_COLS:
                continue
            if object_level == 'Ad' and col in AD_COPY_UPDATE_COLS:
                continue
            params.update(self.update_param(
                object_level, col, value, context))
        if object_level == 'Adset' and set(changes) & TARGETING_UPDATE_COLS:
            params['targeting'] = self.update_targeting(context, changes)
        if not changes:
            raise ValueError('No changes supplied.')
        return fb_object, params

    def live_creative(self, ad_id):
        """The creative a live ad runs, with the fields a copy edit
        reads, as a dict."""
        fields = ','.join(CREATIVE_READ_FIELDS)
        ad = self._live_dict(Ad(str(ad_id)).api_get(
            fields=[f'{Ad.Field.creative}{{{fields}}}']))
        return self._live_dict(ad.get(Ad.Field.creative) or {})

    def copy_creative(self, ad_id, text):
        """A new creative for a live ad: its current one with the changed
        copy laid in, as Ads Manager makes for a text edit. The ad keeps
        its id; Meta reviews it again."""
        live = self.live_creative(ad_id)
        story = copy.deepcopy(live.get(AdCreative.Field.object_story_spec))
        if live.get(AdCreative.Field.asset_feed_spec) or not story:
            raise ValueError(COPY_NOT_EDITABLE)
        _place_ad_copy(story, text)
        params = {AdCreative.Field.object_story_spec: story,
                  AdCreative.Field.contextual_multi_ads: {
                      'enroll_status': 'OPT_OUT'}}
        params.update({field: live[field] for field in CREATIVE_KEPT_FIELDS
                       if live.get(field)})
        created = self.account.create_ad_creative(params=params)
        creative_id = self._live_dict(created).get('id')
        if not creative_id:
            raise ValueError('Meta did not return the new creative.')
        return str(creative_id)

    def update_targeting(self, context, changes):
        """Build the complete requested targeting, including removals; a
        row from before the locations column reads as a blank one."""
        row = dict(context or {}, **changes)
        missing = TARGETING_UPDATE_COLS - {AdSetUpload.locations} - set(row)
        if missing:
            raise ValueError('Rebuild all targeting fields before editing.')
        asu = AdSetUpload
        parts = str(row.get(asu.target) or '').split('|')
        tokens = [[kind, values.split(',')] for kind, _sep, values in (
            part.strip().partition('::') for part in parts) if kind]
        genders = [1 if value == 'M' else 2
                   for value in utl.split_list(row.get(asu.genders))]
        targeting = self.set_target(
            utl.split_list(row.get(asu.country)), tokens,
            row.get(asu.age_min), row.get(asu.age_max), genders,
            utl.split_list(row.get(asu.device)),
            utl.split_list(row.get(asu.pubs)),
            utl.split_list(row.get(asu.pos)),
            locations=row.get(asu.locations),
            location_types=row.get(asu.location_types))
        targeting.setdefault('excluded_custom_audiences', [])
        targeting.setdefault('custom_audiences', [])
        return targeting

    def update_param(self, object_level, col, value, context=None):
        """``{platform_field: platform_value}`` for one
        spreadsheet-space edit, mirroring the create path exactly:
        money x100 to integer cents, datetimes day-bounded then
        tz-suffixed, an ad set's or a campaign's budget routed to
        daily/lifetime via the row's budget type.

        :param col: Spreadsheet-space column name.
        :param value: The new value in spreadsheet space.
        :param context: Optional current file row dict.
        :returns: One-entry params dict for ``api_update``.
        :raises ValueError: When the value can't be transformed.
        """
        field = UPDATE_COLUMN_FIELDS[object_level][col]
        if col == AdSetUpload.bid and value in (None, ''):
            return {'bid_strategy': 'LOWEST_COST_WITHOUT_CAP',
                    'bid_amount': 0}
        if col in MONEY_UPDATE_COLS:
            if col in BUDGET_ROUTES:
                field = routed_budget_field(col, context)
            return {field: money_cents(col, value)}
        if col in DATE_UPDATE_COLS:
            return {field: utl.flight_datetime(
                value, end_of_day=col == AdSetUpload.end_time)}
        if col == AdSetUpload.goal:
            previous = (context or {}).get('_previous_values') or {}
            cap = utl.reach_cap(previous.get(col) or value, value)
            specs = ([{'event': 'IMPRESSIONS', 'interval_days': int(cap[0]),
                       'max_frequency': int(cap[1])}] if cap else [])
            return {'frequency_control_specs': specs}
        return {field: str(value)}

    def set_id_name_dict(self, fb_object, parent_ids=None):
        if not self.has_account():
            logging.warning('No Facebook ad-account id configured.  '
                            'Skipping object lookup.')
            dict_attr = {Campaign: 'cam_dict', AdSet: 'adset_dict',
                         Ad: 'ad_dict'}.get(fb_object)
            if dict_attr:
                setattr(self, dict_attr, [])
            return
        if fb_object == Campaign:
            fields = ['id', 'name']
            self.cam_dict = list(self.account.get_campaigns(fields=fields))
        elif fb_object == AdSet:
            params = None
            if parent_ids:
                params = {
                    "filtering": [{
                        "field": "campaign.id",
                        "operator": "IN",
                        "value": parent_ids,
                    }]
                }
            fields = ['id', 'name', 'campaign_id']
            self.adset_dict = list(self.account.get_ad_sets(
                fields=fields, params=params))
        elif fb_object == Ad:
            params = None
            if parent_ids:
                params = {
                    "filtering": [{
                        "field": "adset.id",
                        "operator": "IN",
                        "value": parent_ids,
                    }]
                }
            fields = ['id', 'name', 'campaign_id', 'adset_id']
            self.ad_dict = list(self.account.get_ads(
                fields=fields, params=params))

    live_edges = {'Campaign': ('get_campaigns', None, None),
                  'Adset': ('get_ad_sets', 'campaign.id', 'campaign_id'),
                  'Ad': ('get_ads', 'adset.id', 'adset_id')}

    @staticmethod
    def _live_dict(obj):
        """A Marketing API object (or a plain mapping) as a dict."""
        if hasattr(obj, 'export_all_data'):
            return dict(obj.export_all_data())
        return dict(obj)

    def list_recent(self, level, limit=25, parent_ids=None):
        """The account's ``level`` objects for the copy-from-account
        picker, most recently changed first. The edges take no sort, so
        only the first ``utl.RECENT_SCAN_CAP`` objects are read."""
        if level not in self.live_edges or not self.has_account():
            return []
        edge, filter_field, parent_key = self.live_edges[level]
        scan = max(limit, utl.RECENT_SCAN_CAP)
        params = {'limit': scan}
        if parent_ids and filter_field:
            params['filtering'] = [{
                'field': filter_field, 'operator': 'IN',
                'value': [str(x) for x in parent_ids]}]
        objects = getattr(self.account, edge)(
            fields=list(LIVE_UPLOADS[level].live_fields), params=params)
        return utl.recent_rows(
            (self._live_dict(obj) for obj in itertools.islice(objects, scan)),
            limit, parent_key=parent_key, created_key='created_time',
            updated_key='updated_time')

    def campaign_to_id(self, campaigns):
        if not self.cam_dict:
            self.set_id_name_dict(Campaign)
        cids = [x['id'] for x in self.cam_dict if x['name'] in campaigns]
        return cids

    def adset_to_id(self, adsets, cids):
        as_and_cam = list(itertools.product(adsets, cids))
        if not self.adset_dict:
            self.set_id_name_dict(AdSet, parent_ids=cids)
        asids = [tuple([x['id'], x['campaign_id']]) for x in self.adset_dict
                 if tuple([x['name'], x['campaign_id']]) in as_and_cam]
        return asids

    @staticmethod
    def campaign_budget(budget_type, budget):
        """A new campaign's budget fields: unshared ad set budgets with no
        ``budget_type``, else the campaign's own budget in cents."""
        budget_type = utl.cell_text(budget_type)
        if not budget_type:
            return {Campaign.Field.is_adset_budget_sharing_enabled: False}
        field = CampaignUpload.budget_type_fields.get(budget_type)
        if not field:
            raise ValueError(
                f'Campaign Budget Type {budget_type!r} is not daily or '
                'lifetime (lower case). Correct it on the Campaign tab, or '
                'clear it to budget each ad set.')
        if not utl.cell_text(budget):
            raise ValueError(
                'This campaign holds the budget but has no amount. Set '
                'Campaign Budget on the Campaign tab.')
        return {field: money_cents(CampaignUpload.budget_value, budget)}

    def create_campaign(self, campaign_name, objective, status, spend_cap,
                        budget_type='', budget=''):
        """Create the campaign unless one of its name exists; a budget
        that cannot be sent fails it (:meth:`campaign_budget`)."""
        if not self.cam_dict:
            self.set_id_name_dict(Campaign)
        existing = [x for x in self.cam_dict if x['name'] == campaign_name]
        if existing:
            logging.warning(campaign_name + ' already in account.  This ' +
                            'campaign was not uploaded.')
            return {'status': 'skipped_exists',
                    'platform_id': existing[0].get('id'),
                    'error_code': None, 'error_message': None}
        try:
            budget_fields = self.campaign_budget(budget_type, budget)
        except ValueError as e:
            return {'status': 'failed', 'platform_id': None,
                    'error_code': 'missing_budget', 'error_message': str(e)}
        self.campaign = Campaign(parent_id=self.account.get_id_assured())
        self.campaign.update({
            Campaign.Field.name: campaign_name,
            Campaign.Field.objective: objective,
            Campaign.Field.status: status,
            Campaign.Field.spend_cap: int(spend_cap),
            Campaign.Field.special_ad_categories: 'NONE',
            **budget_fields,
        })
        try:
            self.campaign.remote_create()
        except FacebookRequestError as e:
            return {'status': 'failed', 'platform_id': None,
                    'error_code': str(e.api_error_code() or '') or None,
                    'error_message': utl.fb_error_detail(e, campaign_name)}
        return {'status': 'created',
                'platform_id': self.campaign.get_id(),
                'error_code': None, 'error_message': None}

    @staticmethod
    def geo_target_search(geos, location_types=Targeting.Field.country):
        """Meta's places matching each of ``geos``, of one location type
        or of every type in a list."""
        if isinstance(location_types, str):
            location_types = [location_types]
        all_geos = []
        for geo in geos:
            params = {
                'q': geo,
                'type': 'adgeolocation',
                'location_types': list(location_types),
            }
            resp = TargetingSearch.search(params=params)
            all_geos.extend(resp)
        return all_geos

    @staticmethod
    def target_search(targets_to_search):
        all_targets = []
        for target in targets_to_search[1]:
            label, marker, selected = str(target).rpartition(' [id:')
            selected = selected[:-1] if marker and selected[-1:] == ']' else ''
            params = {
                'q': label if selected else target,
                'type': 'adinterest',
            }
            resp = TargetingSearch.search(params=params)
            if targets_to_search[0] == 'interest':
                wanted = (selected or str(target)).strip().casefold()
                resp = [row for row in resp
                        if wanted == str(row['id']).casefold()
                        or (not selected
                            and wanted == str(row['name']).casefold())]
                if len(resp) != 1:
                    raise utl.UploaderTargetingError(
                        f'Interest {target!r} needs one exact platform '
                        'match. Review targeting before uploading.')
            if not resp and targets_to_search[0] != 'candidates':
                raise utl.UploaderTargetingError(
                    f'Targeting {target!r} could not be resolved.')
            keys = ('id', 'name', *(
                CANDIDATE_DETAIL if targets_to_search[0] == 'candidates'
                else ()))
            new_tar = [{k: x[k] for k in keys if k in x} for x in resp]
            all_targets.extend(new_tar)
        return all_targets

    @staticmethod
    def _merge_by_id(current, found):
        """``current`` plus every ``found`` row whose id is new."""
        merged = {}
        for row in [*(current or []), *found]:
            merged.setdefault(str(row.get('id')), row)
        return list(merged.values())

    def behavior_search(self, names):
        """Behaviors by name from the account's catalogue, read once."""
        if self._behavior_catalog is None:
            rows = TargetingSearch.search(params={
                'type': 'adTargetingCategory', 'class': 'behaviors'})
            self._behavior_catalog = [
                {'id': x['id'], 'name': x['name']} for x in rows or []]
        hits = []
        for name in names:
            wanted = str(name).strip().casefold()
            exact = [row for row in self._behavior_catalog if wanted in (
                str(row['id']).casefold(), row['name'].casefold())]
            if len(exact) != 1:
                raise utl.UploaderTargetingError(
                    f'Behavior {name!r} needs one exact platform match.')
            hits.append(exact[0])
        return hits

    @staticmethod
    def get_matching_saved_audiences(audiences):
        """The merged targeting spec of every saved audience given.

        An adset cannot reference a saved audience the way it references
        a custom one, so the audience's own spec is read and inlined.  A
        spec that cannot be read is fatal to the adset, not to the run.

        :param audiences: one saved audience id or a list of them
        :returns: the merged targeting spec
        :raises utl.UploaderTargetingError: an id Facebook won't read
        """
        if isinstance(audiences, (str, bytes)):
            audiences = [audiences]
        spec = {}
        for audience in audiences:
            if not audience:
                continue
            try:
                val_aud = SavedAudience(audience).remote_read(
                    fields=['targeting'])
            except FacebookRequestError as e:
                raise utl.UploaderTargetingError(
                    'Saved audience {} could not be read: {}'.format(
                        audience, utl.fb_error_detail(e)))
            spec.update(val_aud.get('targeting') or {})
        return spec

    def get_account_custom_audiences(self):
        """Every custom audience on the account as
        ``[{'id','name','subtype'}]``. Lookalikes live on this edge
        too, carrying subtype ``LOOKALIKE`` — the app layer labels
        them from it so the picker can tell them apart."""
        act_auds = self.account.get_custom_audiences(
            fields=[CustomAudience.Field.name, CustomAudience.Field.id,
                    CustomAudience.Field.subtype])
        return [{'id': x['id'], 'name': x['name'],
                 'subtype': x.get('subtype') or ''} for x in act_auds]

    def get_account_saved_audiences(self):
        """Saved audiences on the account as ``[{'id','name'}]``.  They
        are built in Ads Manager — Facebook exposes no way to create one
        over the API — so the picker only names what already exists."""
        saved = self.account.get_saved_audiences(fields=['id', 'name'])
        return [{'id': x['id'], 'name': x.get('name') or x['id']}
                for x in saved]

    def get_account_pixels(self):
        """Every ads pixel on the account as ``[{'id','name'}]``
        (name falls back to the id when the pixel is unnamed)."""
        pixels = self.account.get_ads_pixels(fields=['id', 'name'])
        return [{'id': x['id'], 'name': x.get('name') or x['id']}
                for x in pixels]

    def get_account_pages(self):
        """Pages the account can promote as ``[{'id','name'}]`` so the
        app layer can offer a page picker for adset/ad page ids."""
        pages = self.account.get_promote_pages(fields=['id', 'name'])
        return [{'id': x['id'], 'name': x.get('name') or x['id']}
                for x in pages]

    def get_user_pages(self):
        """Every Page the token can access (``me/accounts``) as
        ``[{'id','name'}]`` — page ids aren't ad-account-scoped, so the
        picker offers the full set, not just the account's promote-pages.
        """
        pages = User(fbid='me').get_accounts(fields=['id', 'name'])
        return [{'id': x['id'], 'name': x.get('name') or x['id']}
                for x in pages]

    def get_matching_custom_audiences(self, audiences):
        return [a for a in self.get_account_custom_audiences()
                if a['id'] in audiences]

    def get_matching_audience(self, target, targeting):
        """
        Resolves the audience the token declares and returns it in targeting.

        A saved audience is inlined as its own targeting spec, a custom
        audience is attached by id.  The declared type is the one looked
        up: an id that isn't there is reported as missing rather than
        retried as the other type, which turned a typo into a raw Graph
        error that ended the run.

        :param target: List with first item the audience type second audience id
        :param targeting: The dictionary containing all targeting info to update
        :return: The updated targeting dictionary
        :raises utl.UploaderTargetingError: the audience can't be resolved
        """
        audience_id = target[1]
        if isinstance(audience_id, (list, tuple)):
            has_value = any(x for x in audience_id)
        else:
            has_value = bool(audience_id)
        if not has_value:
            logging.warning(
                'Target type {!r} has no audience id (raw value: '
                '{!r}); skipping audience lookup. Fix the '
                'adset_target column if an audience was '
                'intended.'.format(target[0], audience_id))
            return targeting
        if target[0] == self.saved_audience:
            aud_target = self.get_matching_saved_audiences(audience_id)
            overridden = [k for k in aud_target if k in targeting]
            if overridden:
                logging.warning(
                    'Saved audience {} states its own {}; those columns '
                    'in the adset file are overridden by it.'.format(
                        audience_id, ', '.join(sorted(overridden))))
            targeting.update(aud_target)
            return targeting
        aud_target = self.get_matching_custom_audiences(audience_id)
        wanted_ids = set(map(str, audience_id if isinstance(
            audience_id, (list, tuple)) else [audience_id]))
        if wanted_ids - {str(row['id']) for row in aud_target}:
            wanted = audience_id
            if isinstance(wanted, (list, tuple)):
                wanted = ', '.join(str(x) for x in wanted if x)
            raise utl.UploaderTargetingError(
                'Custom audience(s) {} not found on ad account {}.  Pick '
                'the audience with Load from Facebook, or write it as '
                '{}::<id> if it is a saved audience.'.format(
                    wanted, self.act_id, self.saved_audience))
        targeting[Targeting.Field.custom_audiences] = aud_target
        return targeting

    @staticmethod
    def check_additional_positions(targeting, facebook_positions, platform,
                                   split_on_delim=True):
        """
        Additional positions based on platform (messenger or threads) are
        updated in the original positions list and targeting dict

        :param targeting: The full targeting dict to update
        :param facebook_positions: The list of positions to use
        :param platform: messenger or threads
        :param split_on_delim: Split on the platform string
        :return: The updated targeting and facebook_positions
        """
        platform_str = platform.split('_')[0]
        has_messenger = [x for x in facebook_positions if platform_str in x]
        if has_messenger:
            facebook_positions = [x for x in facebook_positions
                                  if x not in has_messenger]
            mess_pos = has_messenger
            if split_on_delim:
                platform_delim = '{}_'.format(platform_str)
                mess_pos = [x.split(platform_delim)[1] for x in has_messenger]
            targeting[platform] = mess_pos
        return targeting, facebook_positions

    @classmethod
    def instagram_positions_for(cls, positions):
        """
        The instagram_positions equivalent of an upload-file position list

        Instagram-native names pass through, Facebook names with an
        Instagram surface translate (feed -> stream), and positions with
        no Instagram surface drop out.  A classmethod because pre-flight
        asks the same question before any account is opened.

        :param positions: The list of positions to translate
        :return: The Instagram position list, deduped, in input order
        """
        ig_positions = []
        for position in positions:
            new_position = (position if position in cls.ig_position_names
                            else cls.ig_position_by_fb.get(position))
            if new_position and new_position not in ig_positions:
                ig_positions.append(new_position)
        return ig_positions

    @classmethod
    def facebook_positions_for(cls, positions):
        """
        The facebook_positions equivalent of an upload-file position list

        Instagram-only names drop out; everything else passes through,
        including a name this class has not caught up with, so a
        placement Meta added since reaches Meta rather than being
        dropped here.

        :param positions: The list of positions to filter
        :return: The Facebook position list, in input order
        """
        return [x for x in positions if x in cls.fb_position_names
                or x not in cls.ig_position_names]

    def set_positions(self, targeting, facebook_positions, publisher_platform):
        """
        Files the positions under every platform being targeted.  The file
        states one position list; each platform runs its own enum, so the
        list is translated and filtered per platform.  A platform left with
        nothing is dropped from publisher_platforms rather than filed
        empty, because an absent position list serves every placement on
        that platform.

        :param targeting: The full targeting dict to update
        :param facebook_positions: The list of positions to use
        :param publisher_platform: The publisher platforms specified
        :return: The updated targeting dictionary
        """
        platforms = publisher_platform or []
        targeting, facebook_positions = self.check_additional_positions(
            targeting, facebook_positions,
            platform=Targeting.Field.messenger_positions)
        targeting, facebook_positions = self.check_additional_positions(
            targeting, facebook_positions,
            platform='threads_positions', split_on_delim=False)
        if 'facebook' not in platforms and 'instagram' not in platforms:
            targeting[Targeting.Field.facebook_positions] = facebook_positions
            return targeting
        by_platform = (
            ('facebook', Targeting.Field.facebook_positions,
             self.facebook_positions_for(facebook_positions)),
            ('instagram', Targeting.Field.instagram_positions,
             self.instagram_positions_for(facebook_positions)))
        for platform, key, positions in by_platform:
            if platform not in platforms:
                continue
            if positions:
                targeting[key] = positions
                continue
            logging.warning(
                'No {} placement runs the positions {}; dropping {} from '
                'publisher_platforms.'.format(
                    platform, facebook_positions, platform))
            current = targeting.get(Targeting.Field.publisher_platforms) or []
            if platform in current and len(current) > 1:
                targeting[Targeting.Field.publisher_platforms] = [
                    x for x in current if x != platform]
        return targeting

    def parse_geo_locations(self, geos, targeting):
        """
        Parses list of geos and returns targeting dict with the locations
        in a way that the fb api can interpret

        :param geos: List of geo strings by default will be include country
        :param targeting: A dictionary that will be added to
        :return: The targeting dictionary
        """
        exclude_dict = {}
        include_dict = {}
        for geo in geos:
            cur_dict = include_dict
            key = Targeting.Field.countries
            if 'exclude' in geo:
                geo = geo.replace('exclude', '')
                cur_dict = exclude_dict
            if 'region' in geo:
                geo = geo.replace('region', '')
                key = Targeting.Field.regions
                geo = self.geo_target_search([geo], location_types='region')
                geo = {'key': geo[0]['key']}
            if key in cur_dict:
                cur_dict[key].append(geo)
            else:
                cur_dict[key] = [geo]
        if include_dict:
            targeting[Targeting.Field.geo_locations] = include_dict
        if exclude_dict:
            targeting[Targeting.Field.excluded_geo_locations] = exclude_dict
        return targeting

    @classmethod
    def token_group(cls, token_type):
        """``(kind, flexible group number)`` of a token type such as
        ``behavior@3``; ``-narrow`` is the second group."""
        token_type = str(token_type)
        if token_type.endswith(cls.narrow_suffix):
            return token_type.removesuffix(cls.narrow_suffix), 2
        kind, marker, number = token_type.partition('@')
        if not marker:
            return kind, 1
        if not number.isdigit() or int(number) < 1:
            raise utl.UploaderTargetingError(
                f'Unknown targeting group in {token_type!r}. Write the '
                'group as a number, such as interest@2.')
        return kind, int(number)

    @classmethod
    def group_token(cls, kind, number):
        """The token type for ``kind`` in flexible group ``number``, the
        inverse of :meth:`token_group`."""
        if number < 2:
            return kind
        if number == 2 and kind == cls.interest_types[0]:
            return cls.interest_narrow
        return f'{kind}@{number}'

    @classmethod
    def canonical_token(cls, token):
        """One targeting token with its type as :meth:`group_token`
        spells it, so every spelling of one group compares equal."""
        kind, sep, values = str(token).partition('::')
        try:
            base, number = cls.token_group(kind)
        except utl.UploaderTargetingError:
            return token
        if not sep or base not in cls.group_keys:
            return token
        return f'{cls.group_token(base, number)}::{values}'

    @classmethod
    def _narrowed(cls, targeting, narrowing):
        """``targeting`` with each ``narrowing`` group ANDed on as its own
        ``flexible_spec`` group after the first group's detailed kinds."""
        if not narrowing:
            return targeting
        base = {key: targeting.pop(key) for key in cls.group_keys.values()
                if targeting.get(key)}
        groups = [base, *targeting.get('flexible_spec', []), *narrowing]
        targeting['flexible_spec'] = [group for group in groups if group]
        return targeting

    def _group_rows(self, kind, target):
        """``(targeting key, rows)`` for one token of a flexible group;
        kinds other than interests and behaviors go out as the cell's ids."""
        if kind in self.interest_types:
            return (Targeting.Field.interests,
                    self.target_search([kind, target[1]]))
        if kind == self.behavior:
            return Targeting.Field.behaviors, self.behavior_search(target[1])
        if kind in self.detail_kinds:
            return kind, [{'id': str(value).strip()} for value in target[1]
                          if str(value).strip()]
        raise utl.UploaderTargetingError(
            f'Unknown targeting type {target[0]!r}. '
            'Review targeting before uploading.')

    def set_target(self, geos, targets, age_min, age_max, gender, device,
                   publisher_platform, facebook_positions, locations='',
                   location_types=''):
        """The ad set's targeting spec: audience tokens first, then the
        detailed targeting of each flexible group and the exclusions."""
        targeting = {"targeting_automation": {"advantage_audience": 0}}
        if geos and geos != ['']:
            targeting = self.parse_geo_locations(geos, targeting)
        targeting = merge_locations(targeting, locations)
        targeting = merge_location_types(targeting, location_types)
        if age_min:
            targeting[Targeting.Field.age_min] = age_min
        if age_max:
            targeting[Targeting.Field.age_max] = age_max
        if gender:
            targeting[Targeting.Field.genders] = gender
        if device and device != ['']:
            targeting[Targeting.Field.device_platforms] = device
        if publisher_platform and publisher_platform != ['']:
            targeting[Targeting.Field.publisher_platforms] = publisher_platform
        if facebook_positions and facebook_positions != ['']:
            targeting = self.set_positions(
                targeting, facebook_positions, publisher_platform)
        tokens = [x for x in targets if x and x[0]]
        for target in tokens:
            if target[0] == self.excluded_custom_audience:
                targeting['excluded_custom_audiences'] = [
                    {'id': value} for value in (
                        target[1] if isinstance(target[1], list)
                        else utl.split_list(target[1]))]
            elif 'audience' in target[0]:
                targeting = self.get_matching_audience(target, targeting)
        later = {}
        for target in tokens:
            if target[0] == self.interest_exclude:
                spec = targeting.setdefault(Targeting.Field.exclusions, {})
                key, found = Targeting.Field.interests, self.target_search(
                    ['interest', target[1]])
            elif 'audience' in target[0]:
                continue
            else:
                kind, number = self.token_group(target[0])
                spec = (targeting if number == 1
                        else later.setdefault(number, {}))
                key, found = self._group_rows(kind, target)
            spec[key] = self._merge_by_id(spec.get(key), found)
        return self._narrowed(
            targeting, [later[number] for number in sorted(later)])

    def create_adset(self, adset_name, cids, opt_goal, bud_type, bud_val,
                     bill_evt, bid_amt, status, start_time, end_time, prom_obj,
                     country, target, age_min, age_max, genders, device, pubs,
                     pos, locations='', dynamic_creative='',
                     location_types=''):
        """Create the ad set in each campaign of ``cids``; a ``campaign``
        ``bud_type`` sends no budget or bid strategy."""
        if not self.adset_dict:
            self.set_id_name_dict(AdSet, parent_ids=cids)
        outcomes = []
        for cid in cids:
            existing = [x for x in self.adset_dict
                        if x['name'] == adset_name
                        and x['campaign_id'] == cid]
            if existing:
                msg = '{} already in campaign.  Adset was not uploaded.'.format(
                    adset_name)
                logging.warning(msg)
                outcomes.append({
                    'status': 'skipped_exists',
                    'platform_id': existing[0].get('id'),
                    'parent_platform_id': cid,
                    'error_code': None, 'error_message': None})
                continue
            try:
                targeting = self.set_target(country, target, age_min, age_max,
                                            genders, device, pubs, pos,
                                            locations=locations,
                                            location_types=location_types)
            except (utl.UploaderTargetingError, ValueError) as e:
                logging.warning('{} was not uploaded: {}'.format(
                    adset_name, e))
                found = isinstance(e, utl.UploaderTargetingError)
                outcomes.append({
                    'status': 'failed', 'platform_id': None,
                    'parent_platform_id': cid,
                    'error_code': ('audience_not_found' if found
                                   else 'invalid_targeting'),
                    'error_message': str(e)})
                continue
            sd = utl.flight_datetime(start_time)
            ed = utl.flight_datetime(end_time, end_of_day=True)
            params = {
                AdSet.Field.name: adset_name,
                AdSet.Field.campaign_id: cid,
                AdSet.Field.billing_event: bill_evt,
                AdSet.Field.status: status,
                AdSet.Field.targeting: targeting,
                AdSet.Field.start_time: sd,
                AdSet.Field.end_time: ed,
            }
            if holds_dynamic(dynamic_creative):
                params[AdSet.Field.is_dynamic_creative] = True
            if bid_amt == '':
                params['bid_strategy'] = 'LOWEST_COST_WITHOUT_CAP'
            else:
                params[AdSet.Field.bid_amount] = int(bid_amt)
            if 'REACH' in opt_goal and '|' in opt_goal:
                opt_goal = opt_goal.split('|')
                interval_days = opt_goal[1]
                max_frequency = opt_goal[2]
                params[AdSet.Field.frequency_control_specs] = [{
                    'event': 'IMPRESSIONS',
                    'interval_days': interval_days,
                    'max_frequency': max_frequency,
                }]
                opt_goal = opt_goal[0]
            if opt_goal in ['CONTENT_VIEW', 'SEARCH', 'ADD_TO_CART',
                            'ADD_TO_WISHLIST', 'INITIATED_CHECKOUT',
                            'ADD_PAYMENT_INFO', 'PURCHASE', 'LEAD',
                            'COMPLETE_REGISTRATION', 'OFFSITE_CONVERSIONS']:
                if not self.pixel:
                    pixel = self.account.get_ads_pixels()
                    self.pixel = pixel[0]['id']
                params[AdSet.Field.promoted_object] = {'pixel_id': self.pixel,
                                                       'custom_event_type':
                                                           opt_goal,
                                                       'page_id': prom_obj}
            elif opt_goal == 'APP_INSTALLS':
                opt_goal = opt_goal.split('|')
                params[AdSet.Field.promoted_object] = {
                    'application_id': opt_goal[1],
                    'object_store_url': opt_goal[2],
                }
            else:
                params[AdSet.Field.optimization_goal] = opt_goal
                if prom_obj:
                    params[AdSet.Field.promoted_object] = {
                        'page_id': prom_obj}
                else:
                    logging.warning(
                        'Adset {!r} has no page_id '
                        '(adset_page_id is blank); skipping '
                        'promoted_object. Set adset_page_id to '
                        'the Facebook page id if needed.'.format(
                            adset_name))
            if bud_type == CAMPAIGN_BUDGET:
                params.pop('bid_strategy', None)
            elif not bud_val:
                msg = 'Budget value missing, did not upload'
                logging.warning(msg)
                outcomes.append({
                    'status': 'failed', 'platform_id': None,
                    'parent_platform_id': cid,
                    'error_code': 'missing_budget',
                    'error_message': 'Budget value missing'})
                continue
            budget_field = AdSetUpload.budget_type_fields.get(bud_type)
            if budget_field:
                params[budget_field] = int(bud_val)
            try:
                created = self.account.create_ad_set(params=params)
            except FacebookRequestError as e:
                outcomes.append({
                    'status': 'failed', 'platform_id': None,
                    'parent_platform_id': cid,
                    'error_code': str(e.api_error_code() or '') or None,
                    'error_message': utl.fb_error_detail(e, adset_name)})
                continue
            outcomes.append({
                'status': 'created',
                'platform_id': created.get('id') if created else None,
                'parent_platform_id': cid,
                'error_code': None, 'error_message': None})
        return outcomes

    def upload_creative(self, creative_class, image_path):
        """Upload into this account and preserve Meta's final failure reason."""
        cre = creative_class(parent_id=self.account.get_id_assured())
        if creative_class == AdImage:
            creative_key = AdImage.Field.filename
            hash_function = cre.get_hash
        elif creative_class == AdVideo:
            creative_key = AdVideo.Field.filepath
            hash_function = cre.get_id
        else:
            return None
        cre[creative_key] = image_path
        for attempt in range(3):
            try:
                cre.remote_create()
                break
            except FacebookRequestError as e:
                if attempt == 2:
                    raise
                logging.warning(f'Request Error retrying: {e}')
                time.sleep(5)
        creative_hash = hash_function()
        return creative_hash

    def get_all_thumbnails(self, vid):
        """Wait a bounded time for Meta to finish generating video covers."""
        video = AdVideo(vid)
        for attempt in range(10):
            thumbnails = [row for row in video.get_thumbnails()
                          if row.get('uri')]
            if thumbnails:
                return thumbnails
            if attempt < 9:
                logging.info(f'Waiting for Meta video {vid} thumbnail.')
                time.sleep(30)
        raise ValueError(
            f'Meta has no thumbnail ready for video {vid}. '
            'Wait for video processing to finish, then retry the ad, '
            'or select a cover image.')

    def get_video_thumbnail(self, vid):
        """Return the preferred cover URL, or the first available frame."""
        thumbnails = self.get_all_thumbnails(vid)
        thumbnail = next((row for row in thumbnails
                          if row.get('is_preferred')), thumbnails[0])
        return thumbnail['uri']

    def get_video_thumbnail_hash(self, vid):
        """Import a generated cover into this account for use by video ads."""
        url = self.get_video_thumbnail(vid)
        with requests.get(url, timeout=(10, 30)) as response:
            response.raise_for_status()
            with tempfile.TemporaryDirectory(prefix='lq-meta-cover-') as tmp:
                path = os.path.join(tmp, 'cover.jpg')
                with open(path, 'wb') as cover:
                    cover.write(response.content)
                image_hash = self.upload_creative(AdImage, path)
        if not image_hash:
            raise ValueError(
                'Meta did not return a video cover. Select a cover image '
                'and retry the ad.')
        return image_hash

    def media_file_names(self, image_hashes=(), video_ids=()):
        """``{image hash or video id: name}`` for media the account holds;
        a batch Meta refuses is logged and left out, as a name only labels."""
        names = {}
        for reader, wanted in ((self._image_names, image_hashes),
                               (self._video_titles, video_ids)):
            wanted = list(dict.fromkeys(str(x) for x in wanted if x))
            for start in range(0, len(wanted), MEDIA_NAME_BATCH):
                batch = wanted[start:start + MEDIA_NAME_BATCH]
                try:
                    names.update(reader(batch))
                except FacebookRequestError as e:
                    logging.warning(
                        'Meta media names not read for %s ids: %s',
                        len(batch), utl.fb_error_detail(e))
        return names

    def _image_names(self, hashes):
        """One call's ``{hash: name}`` from the account's image library."""
        images = self.account.get_ad_images(
            fields=[AdImage.Field.hash, AdImage.Field.name],
            params={'hashes': hashes, 'limit': len(hashes)})
        rows = [self._live_dict(image) for image in images]
        return {str(row['hash']): str(row['name']) for row in rows
                if row.get('hash') and row.get('name')}

    def _video_titles(self, video_ids):
        """One call's ``{video id: title}``, read by id."""
        videos = AdVideo.get_by_ids(video_ids, fields=['title'])
        rows = [self._live_dict(video) for video in videos]
        return {str(row['id']): str(row['title']) for row in rows
                if row.get('id') and row.get('title')}

    @staticmethod
    def request_error(e):
        continue_running = True
        if e._api_error_code == 2:
            logging.warning('Retrying as the call resulted in the following: '
                            + str(e))
        elif e._api_error_code == 100:
            logging.warning('Error: {}'.format(e))
            continue_running = False
        else:
            logging.error('Retrying in 120 seconds as the Facebook API call'
                          'resulted in the following error: ' + str(e))
        return continue_running

    def create_ad(self, ad_name, asids, title, body, desc, cta, durl, url,
                  prom_obj, ig_id, view_tag, ad_status, creative_hash=None,
                  vid_id=None, url_tags=None, multi_advertiser_ads='OPT_OUT',
                  creative_format='', placements=''):
        """Create the ad in each ad set of ``asids``, leaving existing ads
        unchanged; ``url_tags`` are the UTMs Meta appends to the link.
        Multi-advertiser ads default off; pass ``OPT_IN`` to enable them."""
        enrollment = _multi_advertiser_status(multi_advertiser_ads)
        outcomes = []
        for asid in asids:
            existing = _existing_ad(self.ad_dict, ad_name, asid)
            if existing:
                logging.warning(ad_name + ' already in campaign/adset. ' +
                                'This ad was not uploaded.')
                outcomes.append({
                    'status': 'skipped_exists',
                    'platform_id': existing.get('id'),
                    'parent_platform_id': asid[0],
                    'error_code': None, 'error_message': None})
                continue
            if builds_feed(creative_format):
                try:
                    params = self.get_asset_feed_ad_params(
                        ad_name, asid, title, body, desc, cta, durl, url,
                        prom_obj, ig_id, creative_hash, view_tag, ad_status,
                        creative_format=creative_format,
                        placements=placements)
                except ValueError as e:
                    outcomes.append({
                        'status': 'failed', 'platform_id': None,
                        'parent_platform_id': asid[0],
                        'error_code': 'invalid_placements',
                        'error_message': str(e)})
                    continue
            elif vid_id:
                params = self.get_video_ad_params(ad_name, asid, title, body,
                                                  desc, cta, url, prom_obj,
                                                  ig_id, creative_hash, vid_id,
                                                  view_tag, ad_status)
            elif isinstance(creative_hash, list):
                params = self.get_carousel_ad_params(ad_name, asid, title,
                                                     body, desc, cta, durl,
                                                     url, prom_obj, ig_id,
                                                     creative_hash, view_tag,
                                                     ad_status)
            else:
                params = self.get_link_ad_params(ad_name, asid, title, body,
                                                 desc, cta, durl, url,
                                                 prom_obj, ig_id,
                                                 creative_hash, view_tag,
                                                 ad_status)
            creative = params[Ad.Field.creative]
            creative[AdCreative.Field.contextual_multi_ads] = {
                'enroll_status': enrollment}
            if url_tags and str(url_tags) != 'nan':
                params[Ad.Field.creative][AdCreative.Field.url_tags] = str(
                    url_tags)
            created = None
            last_err = None
            for attempt_number in range(100):
                try:
                    created = self.account.create_ad(params=params)
                    break
                except FacebookRequestError as e:
                    last_err = e
                    continue_running = self.request_error(e)
                    if not continue_running:
                        break
            if created is not None:
                outcomes.append({
                    'status': 'created',
                    'platform_id': created.get('id') if created else None,
                    'parent_platform_id': asid[0],
                    'error_code': None, 'error_message': None})
            else:
                outcomes.append({
                    'status': 'failed', 'platform_id': None,
                    'parent_platform_id': asid[0],
                    'error_code': (
                                      str(last_err.api_error_code() or '')
                                      if last_err else None) or None,
                    'error_message': (
                        utl.fb_error_detail(last_err, ad_name)
                        if last_err else 'Unknown error from Facebook')})
        return outcomes

    @staticmethod
    def check_add_instagram_threads_ids(story, ig_id):
        """
        Checks the provided ig_id and sorts into instagram_user_id and
        threads_id (if | in ig_id)

        :param story: Dictionary to update
        :param ig_id: The values to check ids for
        :return: The update story dictionary
        """
        ig_id = str(ig_id)
        if ig_id and ig_id != 'nan':
            if '|' in ig_id:
                ig_id = ig_id.split('|')
                threads_id = ig_id[1].replace('_', '')
                ig_id = ig_id[0].replace('_', '')
                story['threads_user_id'] = threads_id
            story[AdCreativeObjectStorySpec.Field.instagram_user_id] = ig_id
        return story

    def get_video_ad_params(self, ad_name, asid, title, body, desc, cta, url,
                            prom_obj, ig_id, creative_hash, vid_id, view_tag,
                            ad_status):
        data = self.get_video_ad_data(vid_id, body, title, desc, cta, url,
                                      creative_hash)
        story = {
            AdCreativeObjectStorySpec.Field.page_id: str(prom_obj),
            AdCreativeObjectStorySpec.Field.video_data: data
        }
        story = self.check_add_instagram_threads_ids(story, ig_id)
        creative = {
            AdCreative.Field.object_story_spec: story
        }
        params = {Ad.Field.name: ad_name,
                  Ad.Field.status: ad_status,
                  Ad.Field.adset_id: asid[0],
                  Ad.Field.creative: creative}
        if view_tag and str(view_tag) != 'nan':
            params['view_tags'] = [view_tag]
        return params

    def get_link_ad_params(self, ad_name, asid, title, body, desc, cta, durl,
                           url, prom_obj, ig_id, creative_hash, view_tag,
                           ad_status):
        """
        Creates a dictionary to be used for ad upload

        https://developers.facebook.com/docs/marketing-api/ad-creative/asset-feed-spec
        :param ad_name: Name of the ad to upload
        :param asid: ID of the adset for the ad
        :param title: Copy title
        :param body: Copy body
        :param desc: Copy description
        :param cta: Call to action button string
        :param durl: Display URL
        :param url: Link URL
        :param prom_obj: object to promote
        :param ig_id: Instagram Page ID
        :param creative_hash: Hash value of the creative already uploaded
        :param view_tag: Tag that tracks views
        :param ad_status: Paused or active
        :return: params Dictionary representation of the ad
        """
        data = self.get_link_ad_data(body, creative_hash, durl, desc, url,
                                     title, cta)
        story = {
            AdCreativeObjectStorySpec.Field.page_id: str(prom_obj),
            AdCreativeObjectStorySpec.Field.link_data: data
        }
        story = self.check_add_instagram_threads_ids(story, ig_id)
        creative = {
            AdCreative.Field.object_story_spec: story
        }
        params = {Ad.Field.name: ad_name,
                  Ad.Field.status: ad_status,
                  Ad.Field.adset_id: asid[0],
                  Ad.Field.creative: creative}
        if view_tag and str(view_tag) != 'nan':
            params['view_tags'] = [view_tag]
        return params

    @staticmethod
    def get_video_ad_data(vid_id, body, title, desc, cta, url, creative_hash):
        data = {
            AdCreativeVideoData.Field.video_id: vid_id,
            AdCreativeVideoData.Field.message: body,
            AdCreativeVideoData.Field.title: title,
            AdCreativeVideoData.Field.link_description: desc,
            AdCreativeVideoData.Field.call_to_action: {
                'type': cta,
                'value': {
                    'link': url,
                },
            },
        }
        if creative_hash[:4] == 'http':
            data[AdCreativeVideoData.Field.image_url] = creative_hash
        else:
            data[AdCreativeVideoData.Field.image_hash] = creative_hash
        return data

    @staticmethod
    def get_link_ad_data(body, creative_hash, durl, desc, url, title, cta):
        data = {
            AdCreativeLinkData.Field.message: body,
            AdCreativeLinkData.Field.image_hash: creative_hash,
            AdCreativeLinkData.Field.caption: durl,
            AdCreativeLinkData.Field.description: desc,
            AdCreativeLinkData.Field.link: url,
            AdCreativeLinkData.Field.name: title,
            AdCreativeLinkData.Field.call_to_action: {
                'type': cta,
                'value': {
                    'link': url,
                },
            },
        }
        return data

    @staticmethod
    def get_carousel_ad_data(creative_hash, desc, url, title, cta,
                             vid_id=None):
        data = {
            AdCreativeLinkData.Field.description: desc,
            AdCreativeLinkData.Field.link: url,
            AdCreativeLinkData.Field.name: title,
            AdCreativeLinkData.Field.call_to_action: {
                'type': cta,
                'value': {
                    'link': url,
                },
            },
        }
        if creative_hash[:4] == 'http':
            data['picture'] = creative_hash
        else:
            data[AdCreativeVideoData.Field.image_hash] = creative_hash
        if vid_id:
            data[AdCreativeVideoData.Field.video_id] = vid_id
        return data

    @staticmethod
    def get_individual_carousel_param(param_list, idx):
        if idx < len(param_list):
            param = param_list[idx]
        else:
            logging.warning('{} does not have index {}.  Using last available.'
                            ''.format(param_list, idx))
            param = param_list[-1]
        return param

    def get_carousel_ad_params(self, ad_name, asid, title, body, desc, cta,
                               durl, url, prom_obj, ig_id, creative_hash,
                               view_tag, ad_status):
        data = []
        for idx, creative in enumerate(creative_hash):
            current_description = self.get_individual_carousel_param(desc, idx)
            current_url = self.get_individual_carousel_param(url, idx)
            current_title = self.get_individual_carousel_param(title, idx)
            if len(creative) == 1:
                data_ind = self.get_carousel_ad_data(
                    creative_hash=creative[0], desc=current_description,
                    url=current_url, title=current_title, cta=cta)
            else:
                data_ind = self.get_carousel_ad_data(
                    creative_hash=creative[1], desc=current_description,
                    url=current_url, title=current_title, cta=cta,
                    vid_id=creative[0])
            data.append(data_ind)
        link = {
            AdCreativeLinkData.Field.message: body,
            AdCreativeLinkData.Field.link: url[0],
            AdCreativeLinkData.Field.caption: durl,
            AdCreativeLinkData.Field.child_attachments: data,
            AdCreativeLinkData.Field.call_to_action: {
                'type': cta,
                'value': {
                    'link': url[0],
                },
            },
        }
        story = {
            AdCreativeObjectStorySpec.Field.page_id: str(prom_obj),
            AdCreativeObjectStorySpec.Field.link_data: link
        }
        story = self.check_add_instagram_threads_ids(story, ig_id)
        creative = {
            AdCreative.Field.object_story_spec: story
        }
        params = {Ad.Field.name: ad_name,
                  Ad.Field.status: ad_status,
                  Ad.Field.adset_id: asid[0],
                  Ad.Field.creative: creative}
        if view_tag and str(view_tag) != 'nan':
            params['view_tags'] = [view_tag]
        return params

    def get_asset_feed_ad_params(self, ad_name, asid, title, body, desc, cta,
                                 durl, url, prom_obj, ig_id, media, view_tag,
                                 ad_status, creative_format=DYNAMIC_FORMAT,
                                 placements=''):
        """An asset-feed ad's params, dynamic creative or By placement; the
        latter takes :meth:`AdUpload.feed_cards` as ``media``."""
        story = {AdCreativeObjectStorySpec.Field.page_id: str(prom_obj)}
        story = self.check_add_instagram_threads_ids(story, ig_id)
        if is_by_placement(creative_format):
            automatic = (utl.cell_text(creative_format).upper()
                         == PLACEMENT_AUTOMATIC)
            feed = placement_feed_spec(media, title, body, desc, cta, durl,
                                       url, placements, automatic=automatic)
        else:
            feed = asset_feed_spec(media, title, body, desc, cta, durl, url)
        creative = {
            AdCreative.Field.object_story_spec: story,
            AdCreative.Field.asset_feed_spec: feed}
        params = {Ad.Field.name: ad_name,
                  Ad.Field.status: ad_status,
                  Ad.Field.adset_id: asid[0],
                  Ad.Field.creative: creative}
        if view_tag and str(view_tag) != 'nan':
            params['view_tags'] = [view_tag]
        return params


class CampaignUpload(object):
    name = 'campaign_name'
    objective = 'campaign_objective'
    spend_cap = 'campaign_spend_cap'
    status = 'campaign_status'
    special_ad_cateogry = 'special_ad_category'
    budget_type = 'campaign_budget_type'
    budget_value = 'campaign_budget_value'
    budget_type_fields = {'daily': Campaign.Field.daily_budget,
                          'lifetime': Campaign.Field.lifetime_budget}
    snapshot_cols = [objective, spend_cap, status, budget_type,
                     budget_value]
    live_fields = ('id', 'name', 'objective', 'daily_budget',
                   'lifetime_budget', 'created_time', 'updated_time')

    @staticmethod
    def live_budget(fields):
        """``(budget type, amount in cents)`` a live campaign holds, or
        ``('', None)`` when its ad sets hold the budgets."""
        for kind in CampaignUpload.budget_type_fields:
            amount = fields.get(f'{kind}_budget')
            if str(amount or '0') != '0':
                return kind, amount
        return '', None

    @staticmethod
    def settings_from_live(fields):
        """The live campaign's objective and budget type as level-file
        cells; ``create_campaign`` always sends special ad category NONE."""
        cu = CampaignUpload
        return utl.live_settings(
            {cu.objective: fields.get('objective'),
             cu.budget_type: cu.live_budget(fields)[0]})

    def __init__(self, config_file=None):
        self.config_file = config_file
        self.config = None
        self.raw_rows = {}
        self.cam_objective = None
        self.cam_status = None
        self.cam_spend_cap = None
        self.cam_budget_type = ''
        self.cam_budget = ''
        if self.config_file:
            self.load_config(self.config_file)

    def load_config(self, config_file='campaign_upload.xlsx'):
        config_file = os.path.join(config_path, config_file)
        df = pd.read_excel(config_file)
        df = df.dropna(subset=[self.name])
        self.raw_rows = {
            k: utl.snapshot_values(v, self.snapshot_cols)
            for k, v in df.set_index(self.name).to_dict(
                orient='index').items()}
        for col in [self.spend_cap]:
            df[col] = df[col] * 100
        self.config = df.set_index(self.name).to_dict(orient='index')

    def check_config(self, campaign):
        self.check_param(campaign, self.objective, Campaign.Objective)
        self.check_param(campaign, self.status, Campaign.EffectiveStatus)

    def check_param(self, campaign, param, param_class):
        input_param = self.config[campaign][param]
        valid_params = [v for k, v in vars(param_class).items()
                        if not k[-2:] == '__']
        if input_param not in valid_params:
            logging.warning(str(param) + ' not valid.  Use one ' +
                            'of the following names: ' + str(valid_params))

    def set_campaign(self, campaign):
        self.cam_objective = self.config[campaign][self.objective]
        self.cam_spend_cap = self.config[campaign][self.spend_cap]
        self.cam_status = self.config[campaign][self.status]
        self.cam_budget_type = self.config[campaign].get(self.budget_type, '')
        self.cam_budget = self.config[campaign].get(self.budget_value, '')

    def upload_all_campaigns(self, api):
        total_campaigns = str(len(self.config))
        results = []
        for idx, campaign in enumerate(self.config):
            logging.info('Uploading campaign ' + str(idx + 1) + ' of ' +
                         total_campaigns + '.  Campaign Name: ' + campaign)
            results.append(self.upload_campaign(api, campaign))
        return results

    def upload_campaign(self, api, campaign):
        self.check_config(campaign)
        self.set_campaign(campaign)
        outcome = api.create_campaign(
            campaign, self.cam_objective, self.cam_status,
            self.cam_spend_cap, budget_type=self.cam_budget_type,
            budget=self.cam_budget) or {}
        return {
            'source_name': campaign,
            'object_level': 'Campaign',
            'uploader_type': 'Facebook',
            'platform_id': outcome.get('platform_id'),
            'parent_platform_id': None,
            'status': outcome.get('status') or 'failed',
            'error_code': outcome.get('error_code'),
            'error_message': outcome.get('error_message'),
            'pushed_values': self.raw_rows.get(campaign),
        }


class AdSetUpload(object):
    key = 'key'
    name = 'adset_name'
    cam_name = 'campaign_name'
    target = 'adset_target'
    country = 'adset_country'
    locations = 'adset_locations'
    age_min = 'age_min'
    age_max = 'age_max'
    genders = 'genders'
    device = 'device_platforms'
    pubs = 'publisher_platforms'
    pos = 'facebook_positions'
    budget_type = 'adset_budget_type'
    budget_value = 'adset_budget_value'
    budget_type_fields = {'daily': AdSet.Field.daily_budget,
                          'lifetime': AdSet.Field.lifetime_budget}
    goal = 'adset_optimization_goal'
    bid = 'adset_bid_amount'
    start_time = 'adset_start_time'
    end_time = 'adset_end_time'
    status = 'adset_status'
    bill_evt = 'adset_billing_event'
    prom_page = 'adset_page_id'
    dynamic_creative = 'adset_dynamic_creative'
    location_types = 'adset_location_types'
    snapshot_cols = [budget_type, budget_value, goal, bid, start_time,
                     end_time, status, bill_evt, target, country, locations,
                     age_min, age_max, genders, device, pubs, pos,
                     dynamic_creative, location_types]
    live_fields = ('id', 'name', 'campaign_id', 'optimization_goal',
                   'billing_event', 'promoted_object', 'targeting',
                   'frequency_control_specs', 'daily_budget',
                   'lifetime_budget', 'created_time', 'updated_time')
    live_genders = {1: 'M', 2: 'F'}

    @staticmethod
    def live_target_tokens(targeting):
        """The ``type::id,id|…`` cell ``load_config`` reads, from a live
        ad set's audiences, numbered flexible groups and exclusions."""
        first, *later = targeting.get('flexible_spec') or [{}]
        sections = [
            (FbApi.custom_audience, targeting.get('custom_audiences')),
            (FbApi.excluded_custom_audience,
             targeting.get('excluded_custom_audiences'))]
        sections += [(kind, [*(targeting.get(key) or []),
                             *(first.get(key) or [])])
                     for kind, key in FbApi.group_keys.items()]
        for number, group in enumerate(later, 2):
            sections += [(FbApi.group_token(kind, number), group.get(key))
                         for kind, key in FbApi.group_keys.items()]
        sections.append((FbApi.interest_exclude,
                         (targeting.get('exclusions') or {}).get('interests')))
        tokens = []
        for kind, items in sections:
            ids = [str(item['id']) for item in items or [] if item.get('id')]
            if ids:
                tokens.append(f"{kind}::{','.join(ids)}")
        return utl.join_list(tokens)

    @staticmethod
    def live_countries(targeting):
        """The country cell for a live ad set's targeting, each excluded
        country as ``exclude<code>``."""
        included = (targeting.get('geo_locations') or {}).get('countries')
        excluded = (targeting.get('excluded_geo_locations') or {}).get(
            'countries')
        return utl.join_list([*(included or []), *(
            f'exclude{code}' for code in excluded or [])])

    @staticmethod
    def live_locations(targeting):
        """The locations cell for a live ad set's targeting."""
        return locations_cell(targeting.get('geo_locations'),
                              targeting.get('excluded_geo_locations'))

    @staticmethod
    def live_location_types(targeting):
        """The location types cell for a live ad set's targeting: who in
        its places it reaches, as Meta lists them."""
        return utl.join_list((targeting.get('geo_locations') or {}).get(
            LOCATION_TYPES))

    @staticmethod
    def live_goal(fields):
        """The optimization goal as ``create_adset`` reads it, a REACH
        goal carrying its frequency cap as ``REACH|days|max``."""
        goal = fields.get('optimization_goal') or ''
        for spec in fields.get('frequency_control_specs') or []:
            if goal == 'REACH' and spec.get('interval_days'):
                goal = (f"REACH|{spec['interval_days']}|"
                        f"{spec.get('max_frequency', '')}")
        return goal

    @staticmethod
    def settings_from_live(fields):
        """The live ad set's settings as level-file cells, without name,
        status, amounts or dates; gender only when one is targeted, as
        blank means both."""
        asu = AdSetUpload
        targeting = fields.get('targeting') or {}
        genders = [asu.live_genders[g] for g in targeting.get('genders') or []
                   if g in asu.live_genders]
        budgets = [kind for kind in ('daily', 'lifetime')
                   if str(fields.get(f'{kind}_budget') or '0') != '0']
        return utl.live_settings({
            asu.target: asu.live_target_tokens(targeting),
            asu.country: asu.live_countries(targeting),
            asu.locations: asu.live_locations(targeting),
            asu.location_types: asu.live_location_types(targeting),
            asu.age_min: targeting.get('age_min'),
            asu.age_max: targeting.get('age_max'),
            asu.genders: genders[0] if len(genders) == 1 else '',
            asu.device: utl.join_list(targeting.get('device_platforms')),
            asu.pubs: utl.join_list(targeting.get('publisher_platforms')),
            asu.pos: utl.join_list(targeting.get('facebook_positions')),
            asu.budget_type: budgets[0] if budgets else '',
            asu.goal: asu.live_goal(fields),
            asu.bill_evt: fields.get('billing_event'),
            asu.prom_page: (fields.get('promoted_object') or {}).get(
                'page_id')})

    def __init__(self, config_file=None):
        self.config_file = config_file
        self.config = None
        self.raw_rows = {}
        self.as_key = None
        self.as_name = None
        self.as_cam_name = None
        self.as_target = None
        self.as_country = None
        self.as_locations = ''
        self.as_age_min = None
        self.as_age_max = None
        self.as_genders = None
        self.as_device = None
        self.as_pubs = None
        self.as_pos = None
        self.as_budget_type = None
        self.as_budget_value = None
        self.as_goal = None
        self.as_bid = None
        self.as_start_time = None
        self.as_end_time = None
        self.as_status = None
        self.as_bill_evt = None
        self.as_prom_page = None
        self.as_dynamic_creative = ''
        self.as_location_types = ''
        if self.config_file:
            self.load_config(self.config_file)

    def load_config(self, config_file='adset_upload.xlsx'):
        config_file = os.path.join(config_path, config_file)
        df = pd.read_excel(config_file)
        df = df.dropna(subset=[self.name])
        for col in (self.locations, self.dynamic_creative,
                    self.location_types):
            df[col] = df.get(col, '')
        df[self.dynamic_creative] = df[self.dynamic_creative].map(
            dynamic_adset_cell)
        raw = df.copy()
        raw[self.key] = raw[self.cam_name] + raw[self.name]
        self.raw_rows = {
            k: utl.snapshot_values(v, self.snapshot_cols)
            for k, v in raw.set_index(self.key).to_dict(
                orient='index').items()}
        df[self.prom_page] = df[self.prom_page].astype('U').str.strip('_')
        df[self.genders] = df[self.genders].map({'M': [1], 'F': [2]})
        df = self.age_check(df)
        df = df.fillna('')
        for col in [self.budget_value, self.bid]:
            df[col] = df[col] * 100
        df[self.key] = df[self.cam_name] + df[self.name]
        self.config = df.set_index(self.key).to_dict(orient='index')
        for k in self.config:
            for item in [self.cam_name, self.target, self.country, self.device,
                         self.pubs, self.pos]:
                self.config[k][item] = self.config[k][item].split('|')
            for item in [self.target]:
                for idx, target in enumerate(self.config[k][item]):
                    self.config[k][item][idx] = target.split('::')
                    try:
                        self.config[k][item][idx][1] = (self.config[k][item]
                                                        [idx][1].split(','))
                    except IndexError:
                        logging.warning('Adset target: ' + str(k) +
                                        ' was incorrectly formatted for ' +
                                        ' target: ' +
                                        str(self.config[k][item]))

    def age_check(self, df):
        for col in [self.age_min, self.age_max]:
            df.loc[df[col] < 13, col] = 13
            df.loc[df[col] > 65, col] = 65
        df[self.age_min] = np.where(df[self.age_min] > df[self.age_max],
                                    df[self.age_max], df[self.age_min])
        df[self.age_max] = np.where(df[self.age_max] < df[self.age_min],
                                    df[self.age_min], df[self.age_max])
        return df

    def set_adset(self, adset):
        self.as_key = adset
        self.as_name = self.config[adset][self.name]
        self.as_cam_name = self.config[adset][self.cam_name]
        self.as_target = self.config[adset][self.target]
        self.as_country = self.config[adset][self.country]
        self.as_locations = self.config[adset][self.locations]
        self.as_age_min = self.config[adset][self.age_min]
        self.as_age_max = self.config[adset][self.age_max]
        self.as_genders = self.config[adset][self.genders]
        self.as_device = self.config[adset][self.device]
        self.as_pubs = self.config[adset][self.pubs]
        self.as_pos = self.config[adset][self.pos]
        self.as_budget_type = self.config[adset][self.budget_type]
        self.as_budget_value = self.config[adset][self.budget_value]
        self.as_goal = self.config[adset][self.goal]
        self.as_bid = self.config[adset][self.bid]
        self.as_start_time = self.config[adset][self.start_time]
        self.as_end_time = self.config[adset][self.end_time]
        self.as_status = self.config[adset][self.status]
        self.as_bill_evt = self.config[adset][self.bill_evt]
        self.as_prom_page = self.config[adset][self.prom_page]
        self.as_dynamic_creative = self.config[adset][self.dynamic_creative]
        self.as_location_types = self.config[adset][self.location_types]

    def upload_all_adsets(self, api):
        total_adsets = str(len(self.config))
        results = []
        for idx, adset in enumerate(self.config):
            logging.info('Uploading adset ' + str(idx + 1) + ' of ' +
                         total_adsets + '.  Adset Name: ' + adset)
            results.extend(self.upload_adset(api, adset))
        return results

    def upload_adset(self, api, adset):
        self.set_adset(adset)
        return self.format_adset(api)

    def format_adset(self, api):
        cids = api.campaign_to_id(self.as_cam_name)
        if not cids:
            msg = 'Campaign {} does not exist.  {} was not uploaded'.format(
                self.as_cam_name, self.as_name)
            logging.warning(msg)
            return [{
                'source_name': self.as_name,
                'object_level': 'Adset',
                'uploader_type': 'Facebook',
                'platform_id': None,
                'parent_platform_id': None,
                'status': 'skipped_dep_missing',
                'error_code': None,
                'error_message': msg,
                'pushed_values': self.raw_rows.get(self.as_key),
            }]
        outcomes = api.create_adset(
            self.as_name, cids, self.as_goal, self.as_budget_type,
            self.as_budget_value, self.as_bill_evt, self.as_bid,
            self.as_status, self.as_start_time, self.as_end_time,
            self.as_prom_page, self.as_country, self.as_target,
            self.as_age_min, self.as_age_max, self.as_genders,
            self.as_device, self.as_pubs, self.as_pos,
            locations=self.as_locations,
            dynamic_creative=self.as_dynamic_creative,
            location_types=self.as_location_types) or []
        return [{
            'source_name': self.as_name,
            'object_level': 'Adset',
            'uploader_type': 'Facebook',
            'platform_id': o.get('platform_id'),
            'parent_platform_id': o.get('parent_platform_id'),
            'status': o.get('status') or 'failed',
            'error_code': o.get('error_code'),
            'error_message': o.get('error_message'),
            'pushed_values': self.raw_rows.get(self.as_key),
        } for o in outcomes]


class AdUpload(object):
    key = 'key'
    name = 'ad_name'
    cam_name = 'campaign_name'
    adset_name = 'adset_name'
    filename = 'creative_filename'
    prom_page = 'ad_page_id'
    ig_id = 'instagram_page_id'
    link = 'link_url'
    d_link = 'display_url'
    title = 'title'
    body = 'body'
    desc = 'description'
    cta = 'call_to_action'
    view_tag = 'view_tag'
    url_tags = 'url_tags'
    status = 'ad_status'
    multi_advertiser_ads = 'multi_advertiser_ads'
    creative_format = 'creative_format'
    placements = 'creative_placements'
    snapshot_cols = [status, title, body, desc, cta, link, d_link, url_tags,
                     multi_advertiser_ads, creative_format, placements]
    live_fields = ('id', 'name', 'adset_id',
                   'creative{object_story_spec,instagram_actor_id,url_tags}',
                   'created_time', 'updated_time')

    @staticmethod
    def settings_from_live(fields):
        """The live ad's page, Instagram identity and call to action as
        level-file cells; copy, links and media belong to each ad."""
        adu = AdUpload
        creative = fields.get('creative') or {}
        story = creative.get('object_story_spec') or {}
        data = story.get('link_data') or story.get('video_data') or {}
        return utl.live_settings({
            adu.prom_page: story.get('page_id'),
            adu.ig_id: (creative.get('instagram_actor_id')
                        or story.get('instagram_actor_id')),
            adu.cta: (data.get('call_to_action') or {}).get('type')})

    @staticmethod
    def urls_from_live(fields):
        """The live ad's link (a video ad's is on its call to action) and
        URL tags, read for reference, never copied."""
        creative = fields.get('creative') or {}
        story = creative.get('object_story_spec') or {}
        data = story.get('link_data') or story.get('video_data') or {}
        return utl.live_settings({
            'landing': (data.get('link')
                        or utl.dig(data, 'call_to_action.value.link')),
            'url_tags': creative.get('url_tags')})

    def __init__(self, config_file=None):
        self.config_file = config_file
        self.raw_rows = {}
        self.ad_key = None
        self.thumbnail_errors = {}
        self.ad_name = None
        self.ad_cam_name = None
        self.ad_adset_name = None
        self.ad_filename = None
        self.ad_prom_page = None
        self.ad_ig_id = None
        self.ad_link = None
        self.ad_d_link = None
        self.ad_title = None
        self.ad_body = None
        self.ad_desc = None
        self.ad_cta = None
        self.ad_view_tag = None
        self.ad_url_tags = None
        self.ad_status = None
        self.ad_multi_advertiser_ads = 'OPT_OUT'
        self.ad_format = ''
        self.ad_placements = ''
        self.video_ids = set()
        self.config = None
        if self.config_file:
            self.load_config(self.config_file)

    def load_config(self, config_file='ad_upload.xlsx'):
        config_file = os.path.join(config_path, config_file)
        df = pd.read_excel(config_file)
        df = df.dropna(subset=[self.name])
        if self.multi_advertiser_ads not in df:
            df[self.multi_advertiser_ads] = 'OPT_OUT'
        df[self.multi_advertiser_ads] = df[self.multi_advertiser_ads].map(
            _multi_advertiser_status)
        raw = df.copy()
        raw[self.key] = (raw[self.cam_name] + raw[self.adset_name] +
                         raw[self.name])
        self.raw_rows = {
            k: utl.snapshot_values(v, self.snapshot_cols)
            for k, v in raw.set_index(self.key).to_dict(
                orient='index').items()}
        for col in [self.prom_page, self.ig_id]:
            df[col] = df[col].astype(str)
            df[col] = df[col].str.strip('_')
        for col in [self.title, self.body, self.desc, self.filename]:
            df[col] = df[col].replace(np.nan, '', regex=True)
        df[self.key] = df[self.cam_name] + df[self.adset_name] + df[self.name]
        self.config = df.set_index(self.key).to_dict(orient='index')
        for k in self.config:
            self.split_config_by_strings(k)

    def split_config_by_strings(self, k):
        for item in [self.cam_name, self.adset_name, self.filename,
                     self.link, self.title, self.desc]:
            if str(self.config[k][item]) == 'nan':
                self.config[k][item] = ''
            self.config[k][item] = self.config[k][item].split('|')
            if item == self.filename:
                self.config[k][self.filename] = [x.split('::') for x in
                                                 self.config[k][self.filename]]

    def set_ad(self, ad):
        self.ad_key = ad
        self.ad_name = self.config[ad][self.name]
        self.ad_cam_name = self.config[ad][self.cam_name]
        self.ad_adset_name = self.config[ad][self.adset_name]
        self.ad_filename = self.config[ad][self.filename]
        self.ad_prom_page = self.config[ad][self.prom_page]
        self.ad_ig_id = self.config[ad][self.ig_id]
        self.ad_link = self.config[ad][self.link]
        self.ad_d_link = self.config[ad][self.d_link]
        self.ad_title = self.config[ad][self.title]
        self.ad_body = self.config[ad][self.body]
        self.ad_desc = self.config[ad][self.desc]
        self.ad_cta = self.config[ad][self.cta]
        self.ad_status = self.config[ad][self.status]
        if self.view_tag in self.config[ad]:
            self.ad_view_tag = self.config[ad][self.view_tag]
        else:
            self.ad_view_tag = ''
        self.ad_url_tags = self.config[ad].get(self.url_tags, '')
        self.ad_multi_advertiser_ads = self.config[ad].get(
            self.multi_advertiser_ads, 'OPT_OUT')
        self.ad_format = self.config[ad].get(self.creative_format, '')
        self.ad_placements = self.config[ad].get(self.placements, '')
        self.ad_status = self.config[ad][self.status]

    def upload_all_creatives(self, api, creative_class):
        """Resolve files and covers so videos retain their video-ad payload."""
        creatives = list(set(y for k in self.config for x in
                             self.config[k][self.filename] for y in x))
        images = [x for x in creatives
                  if x.split('.')[-1].lower() in utl.static_types]
        videos = [x for x in creatives if x not in images]
        creative_class.upload_all_creatives(api, images, videos)
        self.creative_filename_to_hash(table=creative_class.table)
        self.add_thumbnail_images(api, videos, table=creative_class.table)

    def add_thumbnail_images(self, api, videos, table=None):
        """Fill absent video covers once per asset, isolating failed
        rows; asset-feed ads keep their videos without covers."""
        table = table or {}
        video_ids = {table.get(f'creative/{name}') for name in videos
                     if name.rsplit('.', 1)[-1].lower() in utl.video_types}
        video_ids.discard(None)
        self.video_ids = video_ids
        thumbnails = {}
        errors = {}
        self.thumbnail_errors = {}
        for key, row in self.config.items():
            if builds_feed(row.get(self.creative_format)):
                continue
            for creative in row[self.filename]:
                if len(creative) != 1 or creative[0] not in video_ids:
                    continue
                video_id = creative[0]
                if video_id not in thumbnails and video_id not in errors:
                    try:
                        thumbnails[video_id] = api.get_video_thumbnail_hash(
                            video_id)
                    except FacebookRequestError as error:
                        errors[video_id] = {
                            'error_code': str(error.api_error_code() or ''),
                            'error_message': utl.fb_error_detail(error)}
                    except (OSError, ValueError) as error:
                        message = (str(error) if isinstance(error, ValueError)
                                   else 'Could not import the video cover. '
                                   'Retry the ad or select a cover image.')
                        errors[video_id] = {
                            'error_code': 'video_thumbnail',
                            'error_message': message}
                if video_id in errors:
                    self.thumbnail_errors[key] = errors[video_id]
                else:
                    creative.append(thumbnails[video_id])

    def creative_filename_to_hash(self, table):
        for k in self.config:
            for idx_1, cre in enumerate(self.config[k][self.filename]):
                for idx_2, ind_cre in enumerate(cre):
                    self.config[k][self.filename][idx_1][idx_2] = (
                        table.get(f'creative/{ind_cre}'))
        return table

    def upload_all_ads(self, api, creative_class):
        self.upload_all_creatives(api, creative_class)
        if not api.ad_dict:
            if not api.cam_dict:
                api.set_id_name_dict(Campaign)
            if not api.adset_dict:
                campaign_names = [v['campaign_name'][0] for k, v in
                                  self.config.items()]
                campaign_ids = [x['id'] for x in api.cam_dict if
                                x['name'] in campaign_names]
                api.set_id_name_dict(AdSet, parent_ids=campaign_ids)
            adset_names = [v['adset_name'][0] for k, v in self.config.items()]
            adset_ids = [x['id'] for x in api.adset_dict
                         if x['name'] in adset_names]
            api.set_id_name_dict(Ad, parent_ids=adset_ids)
        total_ads = str(len(self.config))
        results = []
        for idx, ad in enumerate(self.config):
            logging.info('Uploading ad ' + str(idx + 1) + ' of ' + total_ads +
                         '.  Ad Name: ' + ad)
            results.extend(self.upload_ad(ad, api))
        return results

    def upload_ad(self, ad, api):
        self.set_ad(ad)
        return self.format_ad(api)

    def _ad_skip_result(self, message):
        return [{
            'source_name': self.ad_name,
            'object_level': 'Ad',
            'uploader_type': 'Facebook',
            'platform_id': None,
            'parent_platform_id': None,
            'status': 'skipped_dep_missing',
            'error_code': None,
            'error_message': message,
            'pushed_values': self.raw_rows.get(self.ad_key),
        }]

    def format_ad(self, api):
        cids = api.campaign_to_id(self.ad_cam_name)
        asids = api.adset_to_id(self.ad_adset_name, cids)
        if not cids:
            msg = '{} does not exist in the account. {} was not uploaded.' \
                .format(self.ad_cam_name, self.ad_name)
            logging.warning(msg)
            return self._ad_skip_result(msg)
        if not asids:
            msg = '{} does not exist in the account. {} was not uploaded.' \
                .format(self.ad_adset_name, self.ad_name)
            logging.warning(msg)
            return self._ad_skip_result(msg)
        if self.ad_key in self.thumbnail_errors:
            error = self.thumbnail_errors[self.ad_key]
            return self._ad_results(self._thumbnail_failure_results(
                api.ad_dict, asids, error))
        if not self.ad_filename or not all(
                item for creative in self.ad_filename for item in creative):
            return self._ad_skip_result(utl.NO_CREATIVE)
        outcomes = []
        dynamic = is_dynamic(self.ad_format)
        placed = is_by_placement(self.ad_format)
        if dynamic or placed or len(self.ad_filename) > 1:
            media = self.ad_filename
            if dynamic:
                media = self.asset_feed_media()
            elif placed:
                media = self.feed_cards()
            outcomes = api.create_ad(
                self.ad_name, asids, self.ad_title, self.ad_body,
                self.ad_desc, self.ad_cta, self.ad_d_link,
                self.ad_link, self.ad_prom_page, self.ad_ig_id,
                self.ad_view_tag, self.ad_status, media,
                url_tags=self.ad_url_tags,
                multi_advertiser_ads=self.ad_multi_advertiser_ads,
                creative_format=(utl.cell_text(self.ad_format).upper()
                                 if dynamic or placed else ''),
                placements=self.ad_placements)
        elif len(self.ad_filename) == 1 and len(self.ad_filename[0]) == 1:
            outcomes = api.create_ad(
                self.ad_name, asids, self.ad_title[0],
                self.ad_body, self.ad_desc[0], self.ad_cta,
                self.ad_d_link, self.ad_link[0], self.ad_prom_page,
                self.ad_ig_id, self.ad_view_tag, self.ad_status,
                self.ad_filename[0][0], url_tags=self.ad_url_tags,
                multi_advertiser_ads=self.ad_multi_advertiser_ads)
        elif len(self.ad_filename) == 1 and len(self.ad_filename[0]) == 2:
            outcomes = api.create_ad(
                self.ad_name, asids, self.ad_title[0], self.ad_body,
                self.ad_desc[0], self.ad_cta, self.ad_d_link,
                self.ad_link[0], self.ad_prom_page, self.ad_ig_id,
                self.ad_view_tag, self.ad_status,
                self.ad_filename[0][1],
                vid_id=self.ad_filename[0][0], url_tags=self.ad_url_tags,
                multi_advertiser_ads=self.ad_multi_advertiser_ads)
        return self._ad_results(outcomes or [])

    def feed_cards(self):
        """The current asset-feed ad's files in the cell's order, each
        ``(images or videos, asset)`` as Meta's feed lists it."""
        cards = []
        for card in self.ad_filename:
            if len(card) == 1 and card[0] not in self.video_ids:
                cards.append(('images', {'hash': card[0]}))
            else:
                cards.append(('videos', {'video_id': card[0], **(
                    {'thumbnail_hash': card[1]} if len(card) > 1 else {})}))
        return cards

    def asset_feed_media(self):
        """The current dynamic creative ad's media by kind, for Meta to
        mix in no order."""
        media = {'images': [], 'videos': []}
        for kind, asset in self.feed_cards():
            media[kind].append(asset)
        return media

    def _ad_results(self, outcomes):
        return [{
            'source_name': self.ad_name,
            'object_level': 'Ad',
            'uploader_type': 'Facebook',
            'platform_id': o.get('platform_id'),
            'parent_platform_id': o.get('parent_platform_id'),
            'status': o.get('status') or 'failed',
            'error_code': o.get('error_code'),
            'error_message': o.get('error_message'),
            'pushed_values': self.raw_rows.get(self.ad_key),
        } for o in outcomes]

    def _thumbnail_failure_results(self, ads, asids, error):
        outcomes = []
        for asid in asids:
            existing = _existing_ad(ads, self.ad_name, asid)
            if existing:
                outcomes.append({
                    'status': 'skipped_exists',
                    'platform_id': existing.get('id'),
                    'parent_platform_id': asid[0]})
            else:
                outcomes.append({
                    'status': 'failed', 'parent_platform_id': asid[0],
                    **error})
        return outcomes


UPDATE_COLUMN_FIELDS = {
    'Campaign': {
        CampaignUpload.name: Campaign.Field.name,
        CampaignUpload.spend_cap: Campaign.Field.spend_cap,
        CampaignUpload.status: Campaign.Field.status,
        CampaignUpload.budget_value: None,
    },
    'Adset': {
        AdSetUpload.name: AdSet.Field.name,
        AdSetUpload.budget_value: None,
        AdSetUpload.bid: AdSet.Field.bid_amount,
        AdSetUpload.start_time: AdSet.Field.start_time,
        AdSetUpload.end_time: AdSet.Field.end_time,
        AdSetUpload.status: AdSet.Field.status,
        AdSetUpload.goal: AdSet.Field.frequency_control_specs,
        **{col: AdSet.Field.targeting for col in (
            AdSetUpload.target, AdSetUpload.country, AdSetUpload.locations,
            AdSetUpload.age_min, AdSetUpload.age_max, AdSetUpload.genders,
            AdSetUpload.device, AdSetUpload.pubs, AdSetUpload.pos)},
    },
    'Ad': {
        AdUpload.name: Ad.Field.name,
        AdUpload.status: Ad.Field.status,
        **{col: Ad.Field.creative
           for col in (AdUpload.body, AdUpload.title, AdUpload.desc)},
    },
}

AD_COPY_UPDATE_COLS = frozenset((AdUpload.body, AdUpload.title,
                                 AdUpload.desc))
DYNAMIC_LIMITS = {AdUpload.filename: 10, AdUpload.title: 5, AdUpload.body: 5,
                  AdUpload.desc: 5}

AD_COPY_KEYS = {
    AdCreativeObjectStorySpec.Field.link_data: {
        AdUpload.body: AdCreativeLinkData.Field.message,
        AdUpload.title: AdCreativeLinkData.Field.name,
        AdUpload.desc: AdCreativeLinkData.Field.description},
    AdCreativeObjectStorySpec.Field.video_data: {
        AdUpload.body: AdCreativeVideoData.Field.message,
        AdUpload.title: AdCreativeVideoData.Field.title,
        AdUpload.desc: AdCreativeVideoData.Field.link_description},
}

CREATIVE_KEPT_FIELDS = (AdCreative.Field.name, AdCreative.Field.url_tags,
                        AdCreative.Field.degrees_of_freedom_spec,
                        AdCreative.Field.contextual_multi_ads)
CREATIVE_READ_FIELDS = (*CREATIVE_KEPT_FIELDS,
                        AdCreative.Field.object_story_spec,
                        AdCreative.Field.asset_feed_spec)


def _place_ad_copy(story, text):
    """Lay changed copy into a live story spec where the create path puts
    it: carousel cards take one ``|`` part each, other ads the first."""
    kind = next((key for key in AD_COPY_KEYS if story.get(key)), None)
    if not kind:
        raise ValueError("This ad's format has no text the uploader edits.")
    data = story[kind]
    cards = data.get(AdCreativeLinkData.Field.child_attachments) or []
    for col, value in text.items():
        key = AD_COPY_KEYS[kind][col]
        parts = str(value).split('|')
        if col == AdUpload.body:
            data[key] = str(value)
        elif cards:
            for idx, card in enumerate(cards):
                card[key] = parts[min(idx, len(parts) - 1)]
        else:
            data[key] = parts[0]
    for part in (data, *cards):
        if part.get(AdCreativeLinkData.Field.image_hash):
            part.pop(AdCreativeVideoData.Field.image_url, None)
            part.pop(AdCreativeLinkData.Field.picture, None)

TARGETING_UPDATE_COLS = frozenset((
    AdSetUpload.target, AdSetUpload.country, AdSetUpload.locations,
    AdSetUpload.age_min, AdSetUpload.age_max, AdSetUpload.genders,
    AdSetUpload.device, AdSetUpload.pubs, AdSetUpload.pos))
CLEARABLE_UPDATE_COLS = TARGETING_UPDATE_COLS | {AdSetUpload.bid}

LIVE_UPLOADS = {'Campaign': CampaignUpload, 'Adset': AdSetUpload,
                'Ad': AdUpload}

# Columns holding dollars in spreadsheet space — pushed as x100 cents.
MONEY_UPDATE_COLS = (CampaignUpload.spend_cap, CampaignUpload.budget_value,
                     AdSetUpload.budget_value, AdSetUpload.bid)
BUDGET_ROUTES = {
    CampaignUpload.budget_value: (CampaignUpload.budget_type,
                                  CampaignUpload.budget_type_fields),
    AdSetUpload.budget_value: (AdSetUpload.budget_type,
                               AdSetUpload.budget_type_fields)}


def routed_budget_field(col, context):
    """The platform field a budget edit goes to, by the row's budget
    type in ``context``."""
    type_col, fields = BUDGET_ROUTES[col]
    bud_type = str((context or {}).get(type_col) or '').strip()
    if col == AdSetUpload.budget_value and bud_type == CAMPAIGN_BUDGET:
        raise ValueError(CAMPAIGN_HOLDS_BUDGET)
    if bud_type not in fields:
        raise ValueError(
            f'Unknown {type_col} {bud_type!r} — cannot route the budget '
            'update.')
    return fields[bud_type]


def money_cents(col, value):
    """Integer cents for a dollars-in-spreadsheet-space amount.

    Decimal, not float: a budget arrives as text or an Excel float,
    and ``round(19.99 * 100)`` is decided by a binary representation
    that cannot hold 19.99 exactly. Money going to a live platform
    rounds half-up on the decimal digits instead, so what the user
    typed is what gets billed.

    :param col: Spreadsheet-space column name, for the error message.
    :param value: The amount, as text or a number.
    :returns: The amount in whole cents.
    :raises ValueError: When the value is not a number.
    """
    try:
        dollars = decimal.Decimal(str(value).strip().replace(',', ''))
    except (AttributeError, TypeError, decimal.InvalidOperation):
        raise ValueError('{} is not a number: {!r}'.format(col, value))
    return int((dollars * 100).quantize(
        decimal.Decimal('1'), rounding=decimal.ROUND_HALF_UP))

# Columns holding flight datetimes — day-bounded + tz-suffixed like
# the create path.
DATE_UPDATE_COLS = (AdSetUpload.start_time, AdSetUpload.end_time)


class Creative(object):
    """Facebook creative store (filename -> asset hash). This is the
    production reference the shared ``utils.BaseCreativeStore`` was
    extracted from; FB keeps its own ``{path: hash}`` CSV format so
    existing ``creative_hashes.csv`` files stay valid, while AW / DCM /
    Reddit use the shared base.
    """

    key_path = 'creative/'

    def __init__(self, creative_file=None, creative_path='creative/'):
        self.creative_path = creative_path
        self.creative_file = creative_file
        self.creative_path_file = None
        self.fn_col = 'filename'
        self.hash_col = 'hash'
        self.table = None
        if self.creative_file:
            self.load_config(self.creative_file, self.creative_path)

    def set_config_file(self, creative_file, creative_path):
        self.creative_file = creative_file
        self.creative_path = creative_path
        if not self.creative_file or not self.creative_path:
            self.creative_path_file = None
        else:
            self.creative_path_file = self.creative_path + self.creative_file

    def load_config(self, creative_file='creative_hashes.csv',
                    creative_path='creative/'):
        self.set_config_file(creative_file, creative_path)
        if not os.path.isfile(self.creative_path_file):
            df = pd.DataFrame(columns=[self.fn_col, self.hash_col], index=None)
            dir_name = os.path.dirname(os.path.abspath(self.creative_path_file))
            utl.dir_check(dir_name)
            df.to_csv(self.creative_path_file, index=False)
        df = pd.read_csv(self.creative_path_file)
        df[self.hash_col] = df[self.hash_col].str.strip('_')
        self.table = pd.Series(df[self.hash_col].values,
                               index=df[self.fn_col]).to_dict()

    def get_new_creative(self, creatives, creative_path):
        creatives = [(creative_path + x) for x in creatives if str(x) != 'nan']
        new_cre = [x for x in creatives if x not in list(self.table.keys())]
        return new_cre

    def upload_all_creatives(self, api, images, videos,
                             creative_path='creative/'):
        new_vid = self.get_new_creative(videos, creative_path)
        new_img = self.get_new_creative(images, creative_path)
        total_cre = str(len(new_vid + new_img))
        for idx, creative in enumerate(new_img + new_vid):
            logging.info('Uploading creative ' + str(idx + 1) + ' of ' +
                         total_cre + '.  Creative Name: ' + creative)
            if os.path.isfile(creative):
                if creative in new_img:
                    self.upload_creative(api, creative, AdImage)
                elif creative in new_vid:
                    self.upload_creative(api, creative, AdVideo)
            else:
                logging.warning(creative + 'not found.  It was not uploaded')
        self.write_df_to_csv()

    def upload_creative(self, api, creative_filename, creative_class):
        creative_hash = api.upload_creative(creative_class, creative_filename)
        self.table[creative_filename] = creative_hash

    def hold(self, pairs):
        """Record ``(file name, image hash or video id)`` pairs for media
        the ad account already holds and save the store."""
        for name, asset in pairs:
            self.table[f'{self.key_path}{name}'] = str(asset)
        self.write_df_to_csv()

    def release(self, names):
        """Forget the ids kept for ``names`` and save the store."""
        for name in names:
            self.table.pop(f'{self.key_path}{name}', None)
        self.write_df_to_csv()

    @staticmethod
    def dict_to_df(dictionary, first_col, second_col):
        df = pd.Series(dictionary, name=second_col)
        df.index.name = first_col
        df = df.reset_index()
        return df

    def write_df_to_csv(self):
        df = self.dict_to_df(self.table, self.fn_col, self.hash_col)
        df[self.hash_col] = '_' + df[self.hash_col]
        try:
            df.to_csv(self.creative_path_file, index=False)
        except IOError:
            logging.warning(self.creative_file + ' could not be opened.  ' +
                            'This dictionary was not saved.')
