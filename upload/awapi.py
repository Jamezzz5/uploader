import os
import re
import sys
import yaml
import uuid
import base64
import logging
from decimal import Decimal
from decimal import InvalidOperation
from functools import partial
import requests
import numpy as np
import pandas as pd
import datetime as dt
from requests_oauthlib import OAuth2Session
from urllib3.exceptions import ConnectionError, NewConnectionError
import uploader.upload.utils as utl
from uploader.upload.utils import cell_text
from uploader.upload.utils import pipe_list

aw_path = 'aw'
config_path = os.path.join(utl.config_file_path, aw_path)

INLINE_KW_PREFIX = 'kw::'
INLINE_NEG_PREFIX = 'neg::'
INLINE_KW_SEP = ';'
KEYWORD_XSI = 'Keyword'
AG_CRITERIA_SERVICE = 'adGroupCriteria'
CRITERIA_BATCH = 1000
EU_POLITICAL_DEFAULT = 'DOES_NOT_CONTAIN_EU_POLITICAL_ADVERTISING'
CAMPAIGN_CRITERIA_SERVICE = 'campaignCriteria'
CAMPAIGN_SHARED_SET_SERVICE = 'campaignSharedSets'
GEO_TARGET_TYPES = ('PRESENCE', 'PRESENCE_OR_INTEREST', 'SEARCH_INTEREST')
MATCH_TYPES = ('EXACT', 'PHRASE', 'BROAD')
CRITERIA_KINDS = {
    'location': {'type': 'LOCATION', 'table': 'geo_target_constant',
                 'field': 'geoTargetConstant',
                 'collection': 'geoTargetConstants'},
    'language': {'type': 'LANGUAGE', 'table': 'language_constant',
                 'field': 'languageConstant',
                 'collection': 'languageConstants'},
}
DEVICE_TYPES = ('MOBILE', 'TABLET', 'DESKTOP', 'CONNECTED_TV')
DEVICE_SEP = '::'
FREQ_CAP_SEP = ';'
FREQ_EVENT_DEFAULT = 'IMPRESSION'
NAMED_AD_TYPES = (
    'DisplayUploadAd', 'ImageAd', 'LegacyAppInstallAd',
    'ShoppingComparisonListingAd', 'VideoAd', 'VideoResponsiveAd',
    'DemandGenMultiAssetAd', 'DemandGenCarouselAd',
    'DemandGenVideoResponsiveAd', 'DemandGenProductAd')
VIDEO_AD = 'VIDEO_RESPONSIVE_AD'
DEMAND_GEN_VIDEO_AD = 'DEMAND_GEN_VIDEO_RESPONSIVE_AD'
DEMAND_GEN_IMAGE_AD = 'DEMAND_GEN_MULTI_ASSET_AD'
AD_TYPES = (
    ('EXPANDED_TEXT_AD', 'ExpandedTextAd', 'ExpandedTextAd'),
    ('RESPONSIVE_SEARCH_AD', 'responsiveSearchAd', 'responsiveSearchAd'),
    ('RESPONSIVE_DISPLAY_AD', 'ResponsiveDisplayAd', 'ResponsiveDisplayAd'),
    ('IMAGE_AD', 'ImageAd', 'ImageAd'),
    (VIDEO_AD, VIDEO_AD, 'videoResponsiveAd'),
    (DEMAND_GEN_VIDEO_AD, DEMAND_GEN_VIDEO_AD, 'demandGenVideoResponsiveAd'),
    (DEMAND_GEN_IMAGE_AD, DEMAND_GEN_IMAGE_AD, 'demandGenMultiAssetAd'))
AD_TYPE_CELLS = {live: cell for live, cell, _key in AD_TYPES}
AD_TYPE_KEYS = {cell: key for _live, cell, key in AD_TYPES}
ASSET_AD_TYPES = (VIDEO_AD, DEMAND_GEN_VIDEO_AD, DEMAND_GEN_IMAGE_AD)
NO_FILE_AD_TYPES = ('responsiveSearchAd', 'ExpandedTextAd', *ASSET_AD_TYPES)
DEMAND_GEN_AD_TYPES = (DEMAND_GEN_VIDEO_AD, DEMAND_GEN_IMAGE_AD)
YOUTUBE_VIDEO = 'YOUTUBE_VIDEO'
CALL_TO_ACTION = 'CALL_TO_ACTION'
CALL_TO_ACTION_VALUE = re.compile(r'[A-Z][A-Z_]*')
HELD_ASSETS = {
    YOUTUBE_VIDEO: ('youtube_video_asset.youtube_video_id',
                    'youtubeVideoAsset', 'youtubeVideoId'),
    CALL_TO_ACTION: ('call_to_action_asset.call_to_action',
                     'callToActionAsset', 'callToAction')}
DEMAND_GEN = 'DEMAND_GEN'
DEMAND_GEN_BIDDING = {
    'MAXIMIZE_CONVERSIONS': ('maximizeConversions', 'targetCpaMicros',
                             True, False),
    'MAXIMIZE_CONVERSION_VALUE': ('maximizeConversionValue', 'targetRoas',
                                  False, False),
    'TARGET_CPA': ('targetCpa', 'targetCpaMicros', True, True),
    'TARGET_ROAS': ('targetRoas', 'targetRoas', False, True),
    'TARGET_SPEND': ('targetSpend', 'cpcBidCeilingMicros', True, False),
    'TARGET_CPC': ('targetCpc', 'targetCpcMicros', True, True)}
TOTAL_BUDGET = 'TOTAL'
PER_DAY_BUDGET = 'PER_DAY'
BUDGET_PERIODS = ('DAILY', TOTAL_BUDGET, PER_DAY_BUDGET)
DAY_AMOUNT_FOR_TOTAL = (
    'Google holds this budget as one total for the flight, and Budget '
    'Period says Budget is the amount for each day. Set Budget Period to '
    'Total for the flight and Budget to the whole amount.')
DEMAND_GEN_CHANNELS = {
    'YOUTUBE_IN_STREAM': 'youtubeInStream', 'YOUTUBE_IN_FEED': 'youtubeInFeed',
    'YOUTUBE_SHORTS': 'youtubeShorts', 'DISCOVER': 'discover',
    'GMAIL': 'gmail', 'DISPLAY': 'display'}
ALL_CHANNELS = 'ALL_CHANNELS'
CHANNEL_STRATEGIES = {
    ALL_CHANNELS: (), 'ALL_OWNED_AND_OPERATED_CHANNELS': tuple(
        name for name in DEMAND_GEN_CHANNELS if name != 'DISPLAY')}
DEMAND_GEN_CAMPAIGN_PLACES = (
    'Demand Gen campaigns take their locations and languages on each ad '
    'group. Clear Location and Language on the Campaign tab and set Ad '
    'Group Locations and Ad Group Languages on the Adset tab.')
DEMAND_GEN_ONLY_CELLS = (
    'Ad Group Locations, Ad Group Languages and Demand Gen Channels are '
    'for ad groups in a Demand Gen campaign. Clear them on the Adset tab, '
    'or set locations and languages on the Campaign tab.')
DEMAND_GEN_OBSERVATION = (
    'A Demand Gen ad group always serves to its audiences. Clear Audience '
    'Mode on the Adset tab.')
DEMOGRAPHICS = {
    'age_range': ('ageRange', 'AGE_RANGE', (
        'AGE_RANGE_18_24', 'AGE_RANGE_25_34', 'AGE_RANGE_35_44',
        'AGE_RANGE_45_54', 'AGE_RANGE_55_64', 'AGE_RANGE_65_UP',
        'AGE_RANGE_UNDETERMINED')),
    'gender': ('gender', 'GENDER', ('MALE', 'FEMALE', 'UNDETERMINED')),
    'income_range': ('incomeRange', 'INCOME_RANGE', (
        'INCOME_RANGE_0_50', 'INCOME_RANGE_50_60', 'INCOME_RANGE_60_70',
        'INCOME_RANGE_70_80', 'INCOME_RANGE_80_90', 'INCOME_RANGE_90_UP',
        'INCOME_RANGE_UNDETERMINED')),
    'parental_status': ('parentalStatus', 'PARENTAL_STATUS', (
        'PARENT', 'NOT_A_PARENT', 'UNDETERMINED'))}
SHEET_LIST_COLUMNS = ('age_range', 'gender')
AUDIENCE_SEP = '::'
AUDIENCES = {
    'userlist': ('userList', 'USER_LIST', 'userList', 'userLists'),
    'interest': ('userInterest', 'USER_INTEREST', 'userInterestCategory',
                 'userInterests'),
    'custom': ('customAudience', 'CUSTOM_AUDIENCE', 'customAudience',
               'customAudiences'),
    'combined': ('combinedAudience', 'COMBINED_AUDIENCE',
                 'combinedAudience', 'combinedAudiences'),
    'audience': ('audience', 'AUDIENCE', 'audience', 'audiences'),
    'customintent': ('customIntent', 'CUSTOM_INTENT', 'customIntent',
                     'customInterests'),
    'customaffinity': ('customAffinity', 'CUSTOM_AFFINITY', 'customAffinity',
                       'customInterests')}
CONTENT_TARGETS = {
    'topic': ('topic', 'TOPIC', 'topicConstant', 'topicConstants'),
    'placement': ('placement', 'PLACEMENT', 'url', ''),
    'channel': ('youtubeChannel', 'YOUTUBE_CHANNEL', 'channelId', ''),
    'video': ('youtubeVideo', 'YOUTUBE_VIDEO', 'videoId', '')}
TARGETS = {**AUDIENCES, **CONTENT_TARGETS}
TARGET_DIMENSIONS = {'topic': 'TOPIC', 'placement': 'PLACEMENT',
                     'channel': 'PLACEMENT', 'video': 'PLACEMENT'}
CRITERION_KINDS = {
    **{spec[1]: kind for kind, spec
       in {**DEMOGRAPHICS, **TARGETS}.items()},
    **{spec['type']: kind for kind, spec in CRITERIA_KINDS.items()}}
AUDIENCE_MODES = {'TARGETING': False, 'OBSERVATION': True}
AUDIENCE_DIMENSION = 'AUDIENCE'
VIDEO_PLACES = {'IN_FEED': 'inFeedPreference',
                'IN_STREAM': 'inStreamPreference',
                'SHORTS': 'shortsPreference'}
VIDEO_PLACE_SEP = ';'
VIDEO_PLACE_KEY = 'adVideoAssetInventoryPreferences'
PIN_LINES = {'H': ('headlines', 'HEADLINE', 3),
             'D': ('descriptions', 'DESCRIPTION', 2)}
PIN_TOKEN = re.compile(r'([HD])(\d+)::(\d)')


def _snake(name):
    """A REST field name as GAQL spells it (``userList``, ``user_list``)."""
    return ''.join(f'_{char.lower()}' if char.isupper() else char
                   for char in name)


def _enum_word(value):
    """A cell as Google spells an enum value: upper case, ``_`` joined."""
    return '_'.join(str(value or '').upper().split())


def _last_id(resource):
    """The id that ends a resource name such as ``customers/1/x/2``."""
    return str(resource or '').rsplit('/', 1)[-1]


HELD_CRITERION_FIELDS = (
    *(f'ad_group_criterion.{_snake(field)}.type'
      for field, _type, _values in DEMOGRAPHICS.values()),
    *(f'ad_group_criterion.{_snake(field)}.{_snake(key)}'
      for field, _type, key, _collection in TARGETS.values()))
PLACE_CRITERION_FIELDS = {
    kind: f"ad_group_criterion.{kind}.{_snake(spec['field'])}"
    for kind, spec in CRITERIA_KINDS.items()}


def takes_name(ad_type):
    """Whether Google holds a name for this ``AdType``, however the cell
    spells it."""
    ad_type = str(ad_type or '')
    ad_type = AD_TYPE_KEYS.get(ad_type, ad_type)
    return f'{ad_type[:1].upper()}{ad_type[1:]}' in NAMED_AD_TYPES


def device_bids(value):
    """``[(device, multiplier)]`` from a Device Bid Adjustments cell of
    ``|`` separated ``DEVICE::multiplier``, 0 never serving there."""
    bids = {}
    for part in pipe_list(value):
        device, _, number = part.partition(DEVICE_SEP)
        device = _enum_word(device)
        try:
            multiplier = float(number)
        except ValueError:
            multiplier = None
        if device not in DEVICE_TYPES or multiplier is None or not (
                multiplier == 0 or 0.1 <= multiplier <= 10):
            raise ValueError(
                f'Device Bid Adjustments "{part}" is not a device and '
                'multiplier Google Ads takes. Use one of '
                f'{", ".join(DEVICE_TYPES)}, then {DEVICE_SEP}, then 0 or '
                f'a number from 0.1 to 10, such as MOBILE{DEVICE_SEP}0.9.')
        if bids.setdefault(device, multiplier) != multiplier:
            raise ValueError(
                f'Device Bid Adjustments names {device} twice. Keep one '
                'multiplier for it.')
    return list(bids.items())


def frequency_cap(parts):
    """One ``FrequencyCapEntry`` from a cap's ``cap|unit|level[|length
    [|event]]`` parts, length 1 and an impression by default."""
    parts = [str(part).strip() for part in parts]
    amount, unit, level, length, event = (parts + [''] * 5)[:5]
    length = length or '1'
    if not (amount.isdigit() and length.isdigit() and unit and level):
        raise ValueError(
            f'Frequency Cap "{"|".join(parts)}" is not '
            'cap|unit|level|length, such as 5|DAY|ADGROUP|1. Separate '
            f'several caps with a {FREQ_CAP_SEP} character.')
    level = level.upper()
    key = {'eventType': event.upper() or FREQ_EVENT_DEFAULT,
           'timeUnit': unit.upper(),
           'level': 'AD_GROUP' if level == 'ADGROUP' else level,
           'timeLength': int(length)}
    return {'key': key, 'cap': int(amount)}


def criteria_tokens(value):
    """``[(name or id, excluded)]`` from a Location or Language cell:
    ``|``-separated, a leading ``-`` excluding that one. Commas stay in
    a token, as Google's own place names carry them."""
    tokens = []
    for part in str(value or '').split('|'):
        part = part.strip()
        if not part or part.lower() == 'nan':
            continue
        excluded = part.startswith('-')
        name = part[1:].strip() if excluded else part
        if name:
            tokens.append((name, excluded))
    return tokens


def audience_tokens(value):
    """``[(kind, id, excluded)]`` from an Audiences cell of ``|`` separated
    ``kind::id``, a leading ``-`` excluding that one."""
    tokens = {}
    for part in pipe_list(value):
        excluded = part.startswith('-')
        kind, _, audience_id = (part[1:] if excluded else part).partition(
            AUDIENCE_SEP)
        kind, audience_id = kind.strip().lower(), audience_id.strip()
        numbered = kind in TARGETS and TARGETS[kind][3]
        if kind not in TARGETS or not audience_id or (
                numbered and not audience_id.isdigit()):
            raise ValueError(
                f'Audiences "{part}" is not an audience Google Ads takes. '
                f'Use one of {", ".join(TARGETS)}, then {AUDIENCE_SEP}, '
                f'then its id in this account, such as userlist'
                f'{AUDIENCE_SEP}123, or for a placement, channel or video '
                f'its address or YouTube id, such as placement'
                f'{AUDIENCE_SEP}example.com. Put - in front to exclude it.')
        if tokens.setdefault((kind, audience_id), excluded) != excluded:
            raise ValueError(
                f'Audiences "{part}" is both targeted and excluded. Keep '
                'one of the two.')
    return [(kind, audience_id, excluded)
            for (kind, audience_id), excluded in tokens.items()]


def audience_cell(tokens):
    """The Audiences cell :func:`audience_tokens` reads as ``tokens``."""
    return '|'.join(
        f'{"-" if excluded else ""}{kind}{AUDIENCE_SEP}{audience_id}'
        for kind, audience_id, excluded in tokens)


def demographic_values(column, value):
    """The enum values a demographic cell lists, in Google's order, or
    None when a part is not one of them."""
    known = DEMOGRAPHICS[column][2]
    picked = {_enum_word(part) for part in pipe_list(value)}
    if picked - set(known):
        return None
    return [item for item in known if item in picked]


def names_sheet_list(column, value, sheet_lists=()):
    """Whether a demographic cell names a list of the target sheet rather
    than Google's own values; the sheet wins a name both could claim."""
    if column not in SHEET_LIST_COLUMNS:
        return False
    return (str(value or '').strip() in sheet_lists
            or demographic_values(column, value) is None)


def demographic_exclusions(column, value, sheet_lists=()):
    """The enum values to exclude so the ad group reaches only those its
    cell lists; none for a blank cell or a sheet list."""
    if names_sheet_list(column, value, sheet_lists):
        return []
    known = DEMOGRAPHICS[column][2]
    picked = demographic_values(column, value)
    if picked is None:
        label = column.replace('_', ' ').title()
        raise ValueError(
            f'{label} "{value}" is not a list of values Google Ads '
            f'takes. Use any of {", ".join(known)}, with | between them.')
    return [item for item in known if picked and item not in picked]


def held_criteria(row, sheet_lists=()):
    """``(targeted, excluded)`` ``{'kind', 'value'}`` criteria from an ad
    group row's Audiences and demographic cells."""
    targeted, excluded = [], []
    for kind, audience_id, out in audience_tokens(
            row.get(AdGroupUpload.audiences)):
        (excluded if out else targeted).append(
            {'kind': kind, 'value': audience_id})
    for column in DEMOGRAPHICS:
        excluded += [
            {'kind': column, 'value': value} for value
            in demographic_exclusions(column, row.get(column), sheet_lists)]
    return targeted, excluded


def _held_criterion(adgroup_resource, kind, value, negative=False):
    """One ``AdGroupCriterion`` to create for a demographic value, a
    target, or a Demand Gen ad group's location or language."""
    customer = adgroup_resource.split('/')[1]
    if kind in CRITERIA_KINDS:
        return _criterion(customer, '', kind, value, negative,
                          _last_id(adgroup_resource))
    if kind in DEMOGRAPHICS:
        body = {DEMOGRAPHICS[kind][0]: {'type': value}}
    else:
        field, _type, key, collection = TARGETS[kind]
        if kind in AUDIENCES:
            value = f'customers/{customer}/{collection}/{value}'
        elif collection:
            value = f'{collection}/{value}'
        body = {field: {key: value}}
    flag = {'negative': True} if negative else {'status': 'ENABLED'}
    return {'adGroup': adgroup_resource, **flag, **body}


def live_criterion(criterion):
    """``(kind, value)`` of a live ``AdGroupCriterion`` the ad group
    columns hold, or None for any other."""
    kind = CRITERION_KINDS.get(criterion.get('type'))
    if kind in DEMOGRAPHICS:
        value = (criterion.get(DEMOGRAPHICS[kind][0]) or {}).get('type')
    elif kind in CRITERIA_KINDS:
        value = _last_id((criterion.get(kind) or {}).get(
            CRITERIA_KINDS[kind]['field']))
    elif kind:
        field, _type, key, collection = TARGETS[kind]
        value = (criterion.get(field) or {}).get(key)
        value = _last_id(value) if collection else str(value or '')
    else:
        return None
    return (kind, value) if value else None


def video_token(text):
    """``(YouTube id, adVideoAssetInfo or None)`` from one part of a Videos
    cell: an id, or ``id::IN_STREAM;SHORTS`` naming where to prefer it."""
    video_id, marked, places = str(text).partition(AUDIENCE_SEP)
    if not marked:
        return video_id.strip(), None
    picked = {_enum_word(place) for place in places.split(VIDEO_PLACE_SEP)
              if place.strip()}
    if not picked or picked - set(VIDEO_PLACES):
        raise ValueError(
            f'Videos "{text}" does not name where to prefer the video. '
            f'After {AUDIENCE_SEP} use any of {", ".join(VIDEO_PLACES)} '
            f'with {VIDEO_PLACE_SEP} between them, such as dQw4w9WgXcQ'
            f'{AUDIENCE_SEP}IN_STREAM{VIDEO_PLACE_SEP}SHORTS.')
    return video_id.strip(), {VIDEO_PLACE_KEY: {
        field: name in picked for name, field in VIDEO_PLACES.items()}}


def live_video_token(video_id, info):
    """The inverse of :func:`video_token`, or None when the video holds a
    preference the cell cannot."""
    if not info:
        return video_id
    places = info.get(VIDEO_PLACE_KEY) or {}
    picked = [name for name, field in VIDEO_PLACES.items()
              if places.get(field)]
    if (set(info) != {VIDEO_PLACE_KEY} or not picked
            or set(places) != set(VIDEO_PLACES.values())):
        return None
    return f'{video_id}{AUDIENCE_SEP}{VIDEO_PLACE_SEP.join(picked)}'


def pin_tokens(value):
    """``{(list, index): pinnedField}`` from a Pins cell of ``|`` separated
    ``H2::1``, the second headline held to position 1."""
    pins = {}
    for part in pipe_list(value):
        found = PIN_TOKEN.fullmatch(part.replace(' ', '').upper())
        lines, field, most = PIN_LINES[found[1]] if found else ('', '', 0)
        if not found or int(found[2]) < 1 or not 1 <= int(found[3]) <= most:
            raise ValueError(
                f'Pins "{part}" is not a pin Google Ads takes. Use H or D, '
                f'the number of the headline or description, {AUDIENCE_SEP}'
                ' and its position (1 to 3 for a headline, 1 or 2 for a '
                f'description), such as H2{AUDIENCE_SEP}1.')
        pins[(lines, int(found[2]) - 1)] = f'{field}_{found[3]}'
    return pins


def pins_cell(headlines, descriptions):
    """The inverse of :func:`pin_tokens`, or None when a line is pinned
    somewhere the cell cannot name."""
    parts = []
    for letter, lines in (('H', headlines), ('D', descriptions)):
        _list, field, most = PIN_LINES[letter]
        for number, line in enumerate(lines or [], 1):
            pinned = line.get('pinnedField')
            if not pinned:
                continue
            place = pinned.removeprefix(f'{field}_')
            if not (place.isdigit() and 1 <= int(place) <= most):
                return None
            parts.append(f'{letter}{number}{AUDIENCE_SEP}{place}')
    return '|'.join(parts)


def audience_mode(value):
    """An Audience Mode cell as one of :data:`AUDIENCE_MODES`, or ''."""
    text = _enum_word(value)
    if not text or text == 'NAN':
        return ''
    if text not in AUDIENCE_MODES:
        raise ValueError(
            f'Audience Mode "{value}" is not one of '
            f'{", ".join(AUDIENCE_MODES)}.')
    return text


def audience_restrictions(mode, others=()):
    """An ad group's ``targetingSetting``: the ``others`` restrictions,
    then the audience one ``mode`` asks for."""
    restrictions = [restriction for restriction in others if restriction.get(
        'targetingDimension') != AUDIENCE_DIMENSION]
    if mode:
        restrictions.append({'targetingDimension': AUDIENCE_DIMENSION,
                             'bidOnly': AUDIENCE_MODES[mode]})
    return {'targetRestrictions': restrictions}


def live_audience_mode(setting):
    """The Audience Mode cell for a live ad group's ``targetingSetting``."""
    for restriction in (setting or {}).get('targetRestrictions') or []:
        if restriction.get('targetingDimension') == AUDIENCE_DIMENSION:
            return ('OBSERVATION' if restriction.get('bidOnly')
                    else 'TARGETING')
    return ''


def observed_dimensions(setting):
    """The targeting dimensions a live ad group's ``targetingSetting`` only
    observes."""
    return {restriction.get('targetingDimension') for restriction
            in (setting or {}).get('targetRestrictions') or []
            if restriction.get('bidOnly')}


def is_demand_gen(channel):
    """Whether a channel type cell or value names a Demand Gen campaign."""
    return _enum_word(cell_text(channel)) == DEMAND_GEN


def _bid_value(name, value, money):
    """A bid strategy's typed target, money in micros and a ROAS as the
    ratio itself."""
    try:
        amount = Decimal(str(value).replace(',', ''))
    except InvalidOperation:
        amount = None
    if amount is None or not amount.is_finite() or amount <= 0:
        raise ValueError(
            f'Bidding Strategy {name}|{value} needs a number above zero '
            f'after the |, such as {name}|5.')
    return _update_micros(amount) if money else float(amount)


def demand_gen_bidding(strategy):
    """The ``Campaign`` field a Demand Gen ``STRATEGY[|target]`` cell, or
    its ``|`` parts, sets; a money target goes in micros."""
    parts = (strategy.split('|') if isinstance(strategy, str)
             else list(strategy or []))
    parts = [cell_text(part) for part in parts] + ['', '']
    name = _enum_word(parts[0])
    if name not in DEMAND_GEN_BIDDING:
        raise ValueError(
            f'Demand Gen campaigns bid with {", ".join(DEMAND_GEN_BIDDING)}'
            f', not {name or "a blank strategy"}. Change Bidding Strategy '
            'on the Campaign tab.')
    field, key, money, required = DEMAND_GEN_BIDDING[name]
    if not parts[1]:
        if required:
            raise ValueError(
                f'Bidding Strategy {name} needs its target after a |, such '
                f'as {name}|5.')
        return {field: {}}
    return {field: {key: _bid_value(name, parts[1], money)}}


def demand_gen_bid_cell(strategy_type, campaign):
    """The Bidding Strategy cell for a live Demand Gen campaign's
    strategy and target, the inverse of :func:`demand_gen_bidding`."""
    spec = DEMAND_GEN_BIDDING.get(strategy_type)
    if not spec:
        return strategy_type or ''
    field, key, money, _required = spec
    value = (campaign.get(field) or {}).get(key)
    if not value:
        return strategy_type
    amount = Decimal(str(value)) / (1000000 if money else 1)
    return f'{strategy_type}|{amount.normalize():f}'


DEMAND_GEN_BID_FIELDS = tuple(dict.fromkeys(
    f'campaign.{_snake(field)}.{_snake(key)}'
    for field, key, _money, _required in DEMAND_GEN_BIDDING.values()))


def channel_controls(value):
    """The ``demandGenAdGroupSettings`` for a Demand Gen Channels cell,
    None for a blank cell, which leaves every channel on."""
    picked = {_enum_word(part) for part in pipe_list(value)}
    unknown = sorted(picked - set(DEMAND_GEN_CHANNELS))
    if unknown:
        raise ValueError(
            f'Demand Gen Channels "{"|".join(unknown)}" is not a channel '
            f'Google Ads offers. Use any of '
            f'{", ".join(DEMAND_GEN_CHANNELS)}, with | between them.')
    if not picked:
        return None
    return {'channelControls': {'selectedChannels': {
        field: name in picked for name, field in DEMAND_GEN_CHANNELS.items()}}}


def live_channel_controls(settings):
    """The Demand Gen Channels cell for a live ad group's
    ``demandGenAdGroupSettings``, blank for every channel."""
    controls = (settings or {}).get('channelControls') or {}
    strategy = controls.get('channelStrategy')
    if strategy in CHANNEL_STRATEGIES:
        return '|'.join(CHANNEL_STRATEGIES[strategy])
    selected = controls.get('selectedChannels') or {}
    return '|'.join(name for name, field in DEMAND_GEN_CHANNELS.items()
                    if selected.get(field))


DEMAND_GEN_CHANNEL_FIELDS = (
    'ad_group.demand_gen_ad_group_settings.channel_controls.'
    'channel_strategy', *(
        'ad_group.demand_gen_ad_group_settings.channel_controls.'
        f'selected_channels.{_snake(field)}'
        for field in DEMAND_GEN_CHANNELS.values()))


def unnamed_ad_name(group_name, ad_id):
    """The uploader name of an ad Google holds no name for."""
    return f'{group_name} ad {ad_id}'


def unnamed_ad_id(group_name, name):
    """The ad id in a name :func:`unnamed_ad_name` gave an ad of
    ``group_name``, or ``''``."""
    prefix = unnamed_ad_name(group_name, '')
    name = str(name or '')
    ad_id = name[len(prefix):] if name.startswith(prefix) else ''
    return ad_id if ad_id.isdigit() else ''


def expand_named_lists(value, sheet):
    """A Location or Language cell with any token naming a list of the
    target sheet (``aw_target_upload.xlsx``) replaced by that list's
    entries, each keeping the token's exclusion."""
    if sheet is None or sheet.empty:
        return value
    parts = []
    for name, excluded in criteria_tokens(value):
        entries = ([str(x).strip() for x in sheet[name] if str(x).strip()]
                   if name in sheet.columns else [name])
        parts.extend(f'-{entry}' if excluded else entry
                     for entry in entries)
    return '|'.join(parts)


def unknown_criteria_message(names):
    """Why a campaign naming places or languages Google lacks was held."""
    return ('Google Ads has no single location or language named '
            f'{", ".join(names)}. Use the name exactly as Google spells it '
            'or its Google id. Only locations can be excluded.')


def _gaql_text(value):
    """``value`` as a GAQL string literal, or None when it holds both
    quote marks or a backslash, which would escape the closing quote."""
    if '\\' in value:
        return None
    for quote in ("'", '"'):
        if quote not in value:
            return f'{quote}{value}{quote}'
    return None


def _criterion(customer, campaign, kind, criterion_id, excluded,
               adgroup=''):
    """One ``CampaignCriterion`` to create, or with ``adgroup`` the
    ``AdGroupCriterion`` a Demand Gen ad group holds."""
    spec = CRITERIA_KINDS[kind]
    parent = ({'adGroup': f'customers/{customer}/adGroups/{adgroup}'}
              if adgroup else
              {'campaign': f'customers/{customer}/campaigns/{campaign}'})
    body = {**parent,
            kind: {spec['field']: f"{spec['collection']}/{criterion_id}"}}
    if excluded:
        body['negative'] = True
    return body


def _device_criterion(customer, campaign, device, multiplier):
    """One ``CampaignCriterion`` to create: a device's bid adjustment."""
    return {'campaign': f'customers/{customer}/campaigns/{campaign}',
            'device': {'type': device}, 'bidModifier': multiplier}


def geo_target_type(value):
    """Normalize Location Reach, rejecting unknown Google Ads options."""
    text = '_'.join(str(value or '').upper().split())
    if text and text not in GEO_TARGET_TYPES:
        raise ValueError(
            f'Location Reach "{value}" is not a Google Ads option. Use '
            'PRESENCE (people in or regularly in the locations) or '
            'PRESENCE_OR_INTEREST.')
    return text


def expand_match_types(criteria, cell):
    """Expand each keyword into the selected match types.
    Blank selections retain explicitly marked and unmarked keywords."""
    types = list(dict.fromkeys(
        token.strip().upper() for token in str(cell or '').split('|')
        if token.strip()))
    unknown = [token for token in types if token not in MATCH_TYPES]
    if unknown:
        raise ValueError(
            f'Keyword Match Types "{", ".join(unknown)}" is not one of '
            f'{", ".join(MATCH_TYPES)}.')
    if not types:
        return criteria
    expanded, seen = [], set()
    for criterion in criteria or []:
        if criterion.get('xsi_type') != KEYWORD_XSI:
            expanded.append(criterion)
            continue
        for match_type in types:
            key = (str(criterion['text']).casefold(), match_type)
            if key not in seen:
                seen.add(key)
                expanded.append({**criterion, 'matchType': match_type})
    return expanded


def is_inline_keywords(cell):
    """Whether a ``keyword`` cell carries ``kw::``/``neg::`` keywords
    rather than naming a column of ``aw_target_upload.xlsx``."""
    return str(cell or '').strip().startswith(
        (INLINE_KW_PREFIX, INLINE_NEG_PREFIX))


def parse_keyword(text):
    """``(match_type, text)``: ``[x]`` EXACT, ``"x"`` PHRASE, else
    BROAD; None for a blank."""
    value = str(text or '').strip()
    match_type = 'BROAD'
    if value.startswith('[') and value.endswith(']'):
        match_type = 'EXACT'
    elif value.startswith('"') and value.endswith('"'):
        match_type = 'PHRASE'
    value = value.strip('[]"').strip()
    return (match_type, value) if value else None


def parse_inline_keywords(cell):
    """``(positive, negative)`` criteria from an inline cell, shaped as
    ``Target.format_map`` emits them; unknown sections are skipped."""
    positive, negative = [], []
    for section in str(cell or '').split('|'):
        section = section.strip()
        if not section:
            continue
        if section.startswith(INLINE_KW_PREFIX):
            bucket, body = positive, section[len(INLINE_KW_PREFIX):]
        elif section.startswith(INLINE_NEG_PREFIX):
            bucket, body = negative, section[len(INLINE_NEG_PREFIX):]
        else:
            logging.warning('Unknown inline keyword section %r ignored.',
                            section[:40])
            continue
        for raw in body.split(INLINE_KW_SEP):
            parsed = parse_keyword(raw)
            if parsed:
                bucket.append({'xsi_type': KEYWORD_XSI,
                               'matchType': parsed[0], 'text': parsed[1]})
    return positive, negative


def _field_error_text(item):
    """One field error of a refused mutate: its message and field path."""
    location = item.get('location') or {}
    path = '.'.join(str(element['fieldName']) for element
                    in location.get('fieldPathElements') or []
                    if element.get('fieldName'))
    message = str(item.get('message', ''))
    return f'{message} ({path})' if path else message


def _failure_text(err):
    """Google's reason for a refused mutate: the generic top-level
    message, then each field error it stands for."""
    parts = [err.get('message') or '']
    for detail in err.get('details') or []:
        parts.extend(map(_field_error_text, detail.get('errors') or []))
    return ' '.join(parts).strip()


def tracking_urls(obj):
    """A live object's tracking template and final URL suffix, if set."""
    return utl.live_settings({
        'tracking_template': obj.get('trackingUrlTemplate'),
        'url_suffix': obj.get('finalUrlSuffix')})


def _populate_aw_result(result, r, kind=''):
    """Fill ``result`` with platform_id / status / error from a Google
    Ads ``mutate`` response. ``r`` is the ``requests.Response``
    returned by ``AwApi.mutate_service``, or a ``googleAds:mutate``'s
    ``kind`` result.
    """
    body = utl.response_body(r)
    if 'error' in body:
        err = body.get('error') or {}
        utl.fail_result(
            result, _failure_text(err) or 'Unknown error from Google Ads',
            err.get('code'))
        return
    rows = body.get('results') or []
    if kind:
        rows = [response[kind] for response
                in body.get('mutateOperationResponses') or []
                if (response or {}).get(kind)]
    if not rows:
        utl.fail_result(result, 'Google Ads mutate returned no results')
        return
    resource_name = (rows[0] or {}).get('resourceName')
    if resource_name:
        result['platform_id'] = resource_name.rsplit('/', 1)[-1]
    result['status'] = 'created'


def _update_date(value, end=False):
    """Use v24 campaign date-time fields with daily flight boundaries."""
    stamp = pd.to_datetime(value, errors='coerce')
    if pd.isna(stamp):
        raise ValueError('Enter valid campaign flight dates.')
    clock = '23:59:59' if end else '00:00:00'
    return f'{stamp:%Y-%m-%d} {clock}'


def _update_micros(value, days=1):
    """Preserve the create path's total-to-daily conversion without floats."""
    try:
        amount = Decimal(str(value).replace(',', ''))
        if not amount.is_finite() or amount < 0:
            raise ValueError('Enter a finite, non-negative budget or bid.')
        return str(int(amount * 1000000 / days))
    except InvalidOperation as exc:
        raise ValueError('Enter a numeric budget or bid.') from exc


def is_per_day(value):
    """Whether a Budget Period cell says Budget is each day's amount."""
    return _enum_word(cell_text(value)) == PER_DAY_BUDGET


def campaign_daily_micros(row):
    """A file row's budget for one day in micros: its total over its
    flight, or the amount itself when Budget Period says so."""
    per_day = is_per_day(row.get(CampaignUpload.budget_period))
    if per_day and not cell_text(row.get('endDate')):
        return _update_micros(row.get('budget'))
    start = pd.Timestamp(_update_date(row.get('startDate')))
    end = pd.Timestamp(_update_date(row.get('endDate')))
    days = (end - start).days + 1
    if days <= 0:
        raise ValueError('The flight must end on or after it starts.')
    return _update_micros(row.get('budget'), 1 if per_day else days)


def _update_operation(kind, resource, values):
    """REST field masks use the same camel-case paths as the JSON body;
    a nested message names each field it sets, so the rest stays."""
    paths = []
    for key, value in values.items():
        if isinstance(value, dict):
            paths.extend(f'{key}.{sub}' for sub in value)
        else:
            paths.append(key)
    return {kind: {'update': {'resourceName': resource, **values},
                   'updateMask': ','.join(paths)}}


def _rsa_text(row):
    """A responsive search ad's whole headline and description lists and
    display path, as the create path builds them."""
    keys = (*RSA_TEXT_COLS, *RSA_PATHS, 'shortHeadline', 'longHeadline',
            AdUpload.type)
    text = Ad({key: row.get(key) for key in keys}).ad_dict.get(
        'responsiveSearchAd')
    if not text:
        raise ValueError('Only responsive search ads and video responsive '
                         'ads change their copy in place.')
    if len(text['headlines']) < 3 or len(text['descriptions']) < 2:
        raise ValueError('A responsive search ad needs three headlines '
                         'and two descriptions.')
    return text


def _updates_confirmed(operations, body):
    """Each requested resource must have its own successful mutate result:
    the updated or removed one by name, a created one by having one."""
    results = body.get('mutateOperationResponses') or []
    if len(results) != len(operations):
        return False
    for operation, result in zip(operations, results):
        kind, value = next(iter(operation.items()))
        resource = (result.get(kind.replace('Operation', 'Result'))
                    or {}).get('resourceName')
        expected = (value['update']['resourceName'] if 'update' in value
                    else value.get('remove'))
        if not resource or (expected and resource != expected):
            return False
    return True


class AwApi(object):
    version = 24
    base_url = 'https://googleads.googleapis.com/v{}/customers/'.format(version)
    refresh_url = 'https://www.googleapis.com/oauth2/v3/token'
    access_url = '{}:listAccessibleCustomers'.format(base_url[:-1])
    report_url = '/googleAds:searchStream'

    def __init__(self, config_file=None):
        self.config_file = config_file
        self.df = pd.DataFrame()
        self.config = None
        self.configfile = None
        self.client_id = None
        self.client_secret = None
        self.developer_token = None
        self.refresh_token = None
        self.client_customer_id = None
        self.config_list = []
        self.adwords_client = None
        self.client = None
        self.login_customer_id = None
        self.cam_dict = {}
        self.ag_dict = {}
        self.ad_dict = {}
        self.constant_ids = {}
        self.named_ads = None
        self.live_ads = None
        self.demand_gen_ids = None
        self.v = 'v201809'
        if self.config_file:
            self.input_config(self.config_file)

    def input_config(self, config):
        logging.info('Loading Adwords config file: {}'.format(config))
        self.configfile = os.path.join(config_path, config)
        self.load_config()
        self.check_config()
        self.adwords_client = None
        """
        self.adwords_client = (adwords.AdWordsClient.
                               LoadFromStorage(self.configfile))
        """

    def load_config(self):
        try:
            with open(self.configfile, 'r') as f:
                self.config = yaml.safe_load(f)
        except IOError:
            logging.error('{} not found.  Aborting.'.format(self.configfile))
            sys.exit(0)
        self.config = self.config['adwords']
        self.client_id = self.config['client_id']
        self.client_secret = self.config['client_secret']
        self.developer_token = self.config['developer_token']
        self.refresh_token = self.config['refresh_token']
        self.client_customer_id = self.config['client_customer_id']
        self.config_list = [self.config, self.client_id, self.client_secret,
                            self.developer_token, self.refresh_token,
                            self.client_customer_id]
        if 'login_customer_id' in self.config:
            self.login_customer_id = self.config['login_customer_id']
        else:
            self.login_customer_id = ''

    def check_config(self):
        for item in self.config_list:
            if item == '':
                logging.warning('{} not in AW config file.'.format(item))
                sys.exit(0)

    def refresh_client_token(self, extra, attempt=1):
        try:
            token = self.client.refresh_token(self.refresh_url, **extra)
        except requests.exceptions.ConnectionError as e:
            attempt += 1
            if attempt > 100:
                logging.warning('Max retries exceeded: {}'.format(e))
                token = None
            else:
                logging.warning('Connection error retrying 60s: {}'.format(e))
                token = self.refresh_client_token(extra, attempt)
        return token

    def get_client(self):
        token = {'refresh_token': self.refresh_token,
                 'token_type': 'Bearer',
                 'expires_in': 3600,
                 'expires_at': 1504135205.73}
        extra = {'client_id': self.client_id,
                 'client_secret': self.client_secret}
        self.client = OAuth2Session(self.client_id, token=token)
        token = self.refresh_client_token(extra)
        self.client = OAuth2Session(self.client_id, token=token)
        header = self.get_headers()
        return header

    def get_headers(self):
        login_customer_id = str(self.login_customer_id).replace('-', '')
        header = {"Content-Type": "application/json",
                  "developer-token": self.developer_token,
                  "Authorization": "Bearer {}".format(self.refresh_token)}
        if login_customer_id:
            header["login-customer-id"] = login_customer_id
        return header

    def get_report_url(self, url_type=None):
        if not url_type:
            url_type = self.report_url
        cid = self.client_customer_id.replace('-', '')
        url = '{}{}{}'.format(self.base_url, cid, url_type)
        return url

    def request_report(self, report):
        if self.login_customer_id:
            logging.info('Requesting Report.')
            headers = self.get_client()
            report_url = self.get_report_url()
            try:
                r = self.client.post(report_url, json=report, headers=headers)
            except (ConnectionError, NewConnectionError) as e:
                logging.warning('Connection error, retrying: \n{}'.format(e))
                r = self.request_report(report)
        else:
            logging.warning('No login customer id, attempting to find.')
            r = self.find_correct_login_customer_id(report)
        return r

    def find_correct_login_customer_id(self, report):
        headers = self.get_client()
        r = self.client.get(self.access_url, headers=headers)
        response = r.json()
        if 'resourceNames' not in response:
            logging.warning(response)
        customer_ids = response['resourceNames']
        for customer_id in customer_ids:
            customer_id = customer_id.replace('customers/', '')
            logging.info('Attempting customer id: {}'.format(customer_id))
            self.login_customer_id = customer_id
            r = self.request_report(report)
            if r.json() == [] or 'results' in r.json()[0]:
                self.config['login_customer_id'] = self.login_customer_id
                with open(self.configfile, 'w') as f:
                    yaml.dump({'adwords': self.config}, f)
                return r
        logging.warning('Could not find customer ID exiting.')
        sys.exit(0)

    @staticmethod
    def get_operation(operand, operator='ADD'):
        operation = [{
            'operator': operator,
            'operand': x
        } for x in operand]
        return operation

    def mutate_service(self, service, operand, operation='create',
                       update_mask=None, partial_failure=False):
        """
        Makes request to create or update objects (a service) in
        Google Ads.

        :param service: String value of the object to mutate
        :param operand: Dictionary of the object, or a list of them for
            one request carrying several operations
        :param operation: Mutate operation key ('create' or 'update')
        :param update_mask: Comma-joined field mask for updates
        :param partial_failure: Let valid operations land when others
            in the same request are refused
        :return: Response to the request
        """
        url = self.get_report_url(url_type='/{}'.format(service))
        url = '{}:mutate'.format(url)
        operands = operand if isinstance(operand, list) else [operand]
        mask = {'updateMask': update_mask} if update_mask else {}
        body = {'operations': [{operation: item, **mask}
                               for item in operands]}
        if partial_failure:
            body['partialFailure'] = True
        headers = self.get_client()
        r = self.client.post(url, json=body, headers=headers)
        if 'error' in r.json():
            logging.warning('Could not upload: {}'.format(r.json()))
        return r

    def probe_account(self):
        """(ok, message) — one-row GAQL read to verify the customer
        is reachable, for the live pre-flight checks."""
        try:
            r = self.request_report(
                {'query': 'SELECT customer.id FROM customer LIMIT 1'})
            body = r.json() if r is not None else {}
            if isinstance(body, dict) and body.get('error'):
                err = body['error']
                return False, str(err.get('message') or err)
            return True, ''
        except SystemExit:
            return False, 'No accessible customer id for this login.'
        except Exception as e:
            return False, str(e)

    mutate_services_by_level = {'Campaign': 'campaigns',
                                'Adset': 'adGroups', 'Ad': 'adGroupAds'}

    def update_object(self, object_level, platform_id, changes,
                      context=None):
        """Apply one object's edits, budget included, in one atomic mutate;
        an ad keeps its stored ``adgroup~ad`` id in the result."""
        result = utl.new_update_result(platform_id)
        try:
            operations = self.update_operations(
                object_level, platform_id, changes, context)
            if not operations:
                return result
            headers = self.get_client()
            response = self.client.post(
                self.get_report_url('/googleAds:mutate'),
                headers=headers,
                json={'mutateOperations': operations,
                      'partialFailure': False})
            body = utl.response_body(response)
            error = body.get('error') or body.get('partialFailureError')
            if (error or getattr(response, 'status_code', 0) >= 400
                    or not _updates_confirmed(operations, body)):
                error = error or {}
                utl.fail_result(result, error.get('message')
                                or 'Google Ads did not confirm the update.',
                                error.get('code'))
        except (ValueError, TypeError, KeyError,
                requests.RequestException) as exc:
            utl.fail_result(result, exc)
        return result

    def update_operations(self, level, platform_id, changes, context=None):
        """Build every mutation before writing, refusing unknown fields."""
        fields = UPDATE_COLUMN_FIELDS.get(level, {})
        if not changes or set(changes) - set(fields):
            raise ValueError('These Google Ads settings need a replacement.')
        row = dict(context or {}, **changes)
        cid = str(self.client_customer_id or '').replace('-', '')
        pid = str(platform_id).split('~')[-1] if level == 'Ad' else str(
            platform_id)
        if not cid.isdigit() or not pid.isdigit():
            raise ValueError('The saved Google Ads account or object ID '
                             'is invalid.')
        service, operation = UPDATE_SERVICES[level]
        values, body = {}, None
        for col, value in changes.items():
            if level == 'Campaign' and col in (
                    'budget', 'deliveryMethod', *CRITERIA_COLUMNS):
                continue
            if level == 'Adset' and col in ADGROUP_CRITERIA_COLUMNS:
                continue
            field = fields[col]
            if level == 'Campaign' and col in ('startDate', 'endDate'):
                value = _update_date(value, end=col == 'endDate')
            elif level == 'Adset' and col == AdGroupUpload.audience_mode:
                value = self._targeting_setting(pid, value)
                if value is None:
                    continue
            elif level == 'Adset' and col == AdGroupUpload.channels:
                value = channel_controls(value) or {'channelControls': {
                    'channelStrategy': ALL_CHANNELS}}
            elif level == 'Adset' and col == 'bid':
                field = row.get('bid_type') or 'cpcBidMicros'
                if field not in AdGroupUpload.live_bid_types:
                    raise ValueError('Select a supported ad group bid type.')
                value = _update_micros(value)
            elif level == 'Ad' and col == 'finalUrls':
                value = utl.split_list(value)
                if not value:
                    raise ValueError('Enter at least one final URL.')
            elif level == 'Ad' and col in AD_BODY_COLS:
                if body is None:
                    body = self._ad_body(cid, row, changes)
                field, value = body[:2]
            else:
                value = str(value or '')
            values[field] = value
        operations = list(body[2]) if body else []
        if level == 'Campaign' and set(changes) & {
                'budget', 'deliveryMethod', 'startDate', 'endDate'}:
            budget = self._budget_update(pid, row, changes)
            if budget:
                operations.append(budget)
        if values:
            operations.append(_update_operation(
                operation, f'customers/{cid}/{service}/{pid}', values))
        for kind in CRITERIA_KINDS:
            if level == 'Campaign' and kind in changes:
                operations.extend(
                    self._criteria_operations(cid, pid, kind, changes[kind]))
        if level == 'Campaign' and CampaignUpload.device_bids in changes:
            operations.extend(self._device_operations(
                cid, pid, changes[CampaignUpload.device_bids]))
        if level == 'Adset':
            operations.extend(self._adgroup_criteria_operations(
                cid, pid, {col: changes[col] for col
                           in ADGROUP_CRITERIA_COLUMNS if col in changes}))
        return operations

    def _ad_body(self, customer, row, changes):
        """``(field, body, operations)`` for an ad's changed copy and media
        cells: the ``Ad`` field its type keeps them in, its value, and the
        asset creates to run first."""
        columns = [col for col in changes if col in AD_BODY_COLS]
        key = AD_TYPE_KEYS.get(cell_text(row.get(AdUpload.type)))
        fields = ASSET_AD_FIELDS.get(key)
        held = (*RSA_TEXT_COLS, *RSA_PATHS) if fields is None else {
            cell for _kind, cells in fields.values() for cell in cells}
        stray = [col for col in columns if col not in held]
        if stray:
            labels = ', '.join(
                _snake(col).replace('_', ' ').title() for col in stray)
            where = ('responsive search ads only.'
                     if stray == [AdUpload.pins] else
                     'video and Demand Gen ads only, and only on a type '
                     'that shows it.')
            raise ValueError(f'{labels} changes in place on {where}')
        if fields is not None:
            return key, *self._asset_ad_body(customer, row, key, columns)
        text = _rsa_text(row)
        body = {}
        if set(columns) & set(RSA_TEXT_COLS):
            body = {field: text[field]
                    for field in ('headlines', 'descriptions')}
        for column, path in RSA_PATHS.items():
            if column in columns:
                body[path] = text.get(path, '')
        return 'responsiveSearchAd', body, []

    def _asset_ad_body(self, customer, row, key, columns=None):
        """``(body, operations)`` for an asset-built ad of type ``key``,
        with ``columns`` only the fields those changed cells feed."""
        message = missing_asset_parts(key, row, columns)
        if message:
            raise ValueError(message)
        body, operations = {}, []
        for field, (kind, cells) in ASSET_AD_FIELDS[key].items():
            if columns is not None and not set(cells) & set(columns):
                continue
            texts = _cell_texts(row, cells)
            if kind in (_VIDEOS, _CALLS):
                places = []
                if kind == _VIDEOS:
                    texts, places = video_places(key, texts)
                assets, created = self._held_assets(
                    customer, *_asset_values(kind, texts), len(operations))
                operations += created
                body[field] = [{'asset': asset} for asset in assets]
                for entry, info in zip(body[field], places):
                    if info:
                        entry['adVideoAssetInfo'] = info
            elif kind == _IMAGES:
                body[field] = [{'asset': _image_asset(customer, image_id)}
                               for image_id in texts]
            elif kind == _TEXTS:
                body[field] = [{'text': text} for text in texts]
            elif kind == _TEXT:
                body[field] = {'text': texts[0]} if texts else None
            else:
                body[field] = ''.join(texts)
        return body, operations

    def asset_ad_operations(self, ad):
        """Put a video or Demand Gen ad's own field on ``ad`` and return the
        asset creates its ``googleAds:mutate`` runs first."""
        customer = self.client_customer_id.replace('-', '')
        key = AD_TYPE_KEYS[ad.AdType]
        body, operations = self._asset_ad_body(customer, vars(ad), key)
        ad.ad_dict[key] = {field: value for field, value in body.items()
                           if value not in (None, '', [])}
        ad.set_operand()
        return operations

    def _held_assets(self, customer, asset_type, values, taken=0):
        """``(resources, operations)``: this account's asset of
        ``asset_type`` for each value, and a create under a temporary
        resource name after ``taken`` for each it lacks."""
        if not values:
            return [], []
        path, message, key = HELD_ASSETS[asset_type]
        quoted = ', '.join(map(_gaql_text, dict.fromkeys(values)))
        rows = self._search_rows(
            f'SELECT asset.resource_name, asset.{path} FROM asset '
            f"WHERE asset.type = '{asset_type}' AND "
            f'asset.{path} IN ({quoted})')
        held = {}
        for row in rows:
            asset = row.get('asset') or {}
            if asset.get('resourceName'):
                held.setdefault((asset.get(message) or {}).get(key),
                                asset['resourceName'])
        operations = []
        for value in dict.fromkeys(values):
            if value not in held:
                held[value] = (f'customers/{customer}/assets/'
                               f'-{taken + len(operations) + 1}')
                operations.append({'assetOperation': {'create': {
                    'resourceName': held[value], 'type': asset_type,
                    message: {key: value}}}})
        return [held[value] for value in values], operations

    def named_ad_id(self, adgroup_resource, name):
        """The ``adgroup~ad`` id of the ad called ``name`` in an ad group,
        or ``''``; only types Google names are found."""
        self._read_live_ads()
        return self.named_ads.get((_last_id(adgroup_resource), str(name)), '')

    def unnamed_ad_live_id(self, adgroup_resource, group_name, name):
        """The ``adgroup~ad`` id of the live ad in this ad group whose id
        the :func:`unnamed_ad_name` in ``name`` holds, or ``''``."""
        ad_id = unnamed_ad_id(group_name, name)
        if not ad_id:
            return ''
        self._read_live_ads()
        group = _last_id(adgroup_resource)
        return (f'{group}~{ad_id}' if (group, ad_id) in self.live_ads
                else '')

    def _read_live_ads(self):
        """Read the account's ads that are not removed, once a run."""
        if self.named_ads is not None:
            return
        rows = self._search_rows(
            'SELECT ad_group.id, ad_group_ad.ad.id, ad_group_ad.ad.name '
            "FROM ad_group_ad WHERE ad_group_ad.status != 'REMOVED'")
        named, live = {}, set()
        for row in rows:
            ad = (row.get('adGroupAd') or {}).get('ad') or {}
            group = str((row.get('adGroup') or {}).get('id') or '')
            if not (group and ad.get('id')):
                continue
            live.add((group, str(ad['id'])))
            if ad.get('name'):
                named.setdefault((group, ad['name']), f"{group}~{ad['id']}")
        self.named_ads, self.live_ads = named, live

    def demand_gen_campaigns(self):
        """The ids of the account's Demand Gen campaigns, read once a run."""
        if self.demand_gen_ids is None:
            rows = self._search_rows(
                'SELECT campaign.id, campaign.advertising_channel_type '
                'FROM campaign WHERE campaign.advertising_channel_type = '
                f"'{DEMAND_GEN}' AND campaign.status != 'REMOVED'")
            self.demand_gen_ids = {
                str(campaign.get('id')) for campaign in (
                    row.get('campaign') or {} for row in rows)
                if is_demand_gen(campaign.get('advertisingChannelType'))}
        return self.demand_gen_ids

    def _search_rows(self, query):
        """Every row a GAQL read returns across its stream pages.

        :raises ValueError: Google refused the read
        """
        response = self.request_report({'query': query})
        body = response.json() if response is not None else {}
        pages = body if isinstance(body, list) else [body]
        for page in pages:
            if isinstance(page, dict) and page.get('error'):
                raise ValueError(_failure_text(page['error'])
                                 or 'Google Ads refused the read.')
        return [row for page in pages if isinstance(page, dict)
                for row in page.get('results', [])]

    def _constant_ids(self, kind, names):
        """``{name: id}`` for location or language names matched exactly,
        ``''`` where none or several match. A comma'd location matches the
        full place name, and a shared bare name takes its one country."""
        spec = CRITERIA_KINDS[kind]
        table = spec['table']
        missing = [name for name in dict.fromkeys(names)
                   if (kind, name) not in self.constant_ids]
        places = kind == 'location'
        full = [name for name in missing if places and ',' in name]
        bare = [name for name in missing if not (places and ',' in name)]
        kinds = f', {table}.target_type' if places else ''
        found = {}
        for column, key, group in (('canonical_name', 'canonicalName', full),
                                   ('name', 'name', bare)):
            quoted = [text for text in map(_gaql_text, group) if text]
            if not quoted:
                continue
            for row in self._search_rows(
                    f'SELECT {table}.id, {table}.{column}{kinds} FROM '
                    f'{table} WHERE {table}.{column} IN '
                    f'({", ".join(quoted)})'):
                constant = row.get(spec['field']) or {}
                found.setdefault(constant.get(key), []).append(constant)
        for name in missing:
            matches = found.get(name) or []
            if len(matches) > 1:
                matches = [match for match in matches
                           if match.get('targetType') == 'Country']
            self.constant_ids[(kind, name)] = (
                str(matches[0].get('id')) if len(matches) == 1 else '')
        return {name: self.constant_ids[(kind, name)] for name in names}

    def criteria_ids(self, kind, value):
        """``(wanted, unknown)`` for a Location or Language cell:
        ``[(criterion id, excluded)]`` and the tokens Google cannot take."""
        tokens = criteria_tokens(value)
        found = self._constant_ids(
            kind, [name for name, _ in tokens if not name.isdigit()])
        wanted, unknown = {}, []
        for name, excluded in tokens:
            criterion_id = name if name.isdigit() else found[name]
            if not criterion_id or (excluded and kind != 'location'):
                unknown.append(f'-{name}' if excluded else name)
            else:
                wanted[(criterion_id, excluded)] = None
        return list(wanted), unknown

    def _criteria_operations(self, customer, campaign, kind, value):
        """The removes and creates that make a live campaign's locations
        or languages the cell's, leaving the ones it already has.

        :raises ValueError: a name Google has no single entry for
        """
        wanted, unknown = self.criteria_ids(kind, value)
        if unknown:
            raise ValueError(unknown_criteria_message(unknown))
        rows = self._search_rows(
            'SELECT campaign_criterion.criterion_id, '
            'campaign_criterion.negative, campaign_criterion.resource_name '
            f'FROM campaign_criterion WHERE campaign.id = {campaign} AND '
            f"campaign_criterion.type = '{CRITERIA_KINDS[kind]['type']}'")
        current = {}
        for row in rows:
            criterion = row.get('campaignCriterion') or {}
            key = (str(criterion.get('criterionId')),
                   bool(criterion.get('negative')))
            current[key] = criterion.get('resourceName')
        keep = set(wanted)
        removes = [{'campaignCriterionOperation': {'remove': name}}
                   for key, name in current.items() if key not in keep]
        creates = [{'campaignCriterionOperation': {'create': _criterion(
                       customer, campaign, kind, criterion_id, excluded)}}
                   for criterion_id, excluded in wanted
                   if (criterion_id, excluded) not in current]
        return removes + creates

    def _device_operations(self, customer, campaign, value):
        """The updates and creates that make a live campaign's device bid
        adjustments the cell's; a device it drops goes back to 1."""
        wanted = dict(device_bids(value))
        rows = self._search_rows(
            'SELECT campaign_criterion.resource_name, '
            'campaign_criterion.device.type, '
            'campaign_criterion.bid_modifier FROM campaign_criterion '
            f'WHERE campaign.id = {campaign} AND '
            "campaign_criterion.type = 'DEVICE'")
        operations = []
        for row in rows:
            criterion = row.get('campaignCriterion') or {}
            device = (criterion.get('device') or {}).get('type')
            if device not in DEVICE_TYPES:
                continue
            live = criterion.get('bidModifier')
            live = 1.0 if live is None else float(live)
            multiplier = wanted.pop(device, 1.0)
            if live != multiplier:
                operations.append(_update_operation(
                    'campaignCriterionOperation', criterion['resourceName'],
                    {'bidModifier': multiplier}))
        operations += [{'campaignCriterionOperation': {
                           'create': _device_criterion(
                               customer, campaign, device, multiplier)}}
                       for device, multiplier in wanted.items()]
        return operations

    def _adgroup_criteria_operations(self, customer, adgroup, cells):
        """The removes, then creates, that make a live ad group's criteria
        of the changed ``{column: cell}`` kinds the cells'."""
        kinds, keep, create = self._wanted_adgroup_criteria(cells)
        if not kinds:
            return []
        types = ', '.join(f"'{name}'" for name, kind
                          in CRITERION_KINDS.items() if kind in kinds)
        fields = [*HELD_CRITERION_FIELDS, *(
            field for kind, field in PLACE_CRITERION_FIELDS.items()
            if kind in kinds)]
        rows = self._search_rows(
            'SELECT ad_group_criterion.resource_name, '
            'ad_group_criterion.type, ad_group_criterion.negative, '
            f'{", ".join(fields)} FROM ad_group_criterion '
            f'WHERE ad_group.id = {adgroup} '
            f'AND ad_group_criterion.type IN ({types}) '
            "AND ad_group_criterion.status != 'REMOVED'")
        live = {}
        for row in rows:
            criterion = row.get('adGroupCriterion') or {}
            kind, value = live_criterion(criterion) or ('', '')
            if kind not in kinds or (kind in DEMOGRAPHICS and value
                                     not in DEMOGRAPHICS[kind][2]):
                continue
            key = (kind, value, bool(criterion.get('negative')))
            live[key] = criterion.get('resourceName')
        resource = f'customers/{customer}/adGroups/{adgroup}'
        operation = 'adGroupCriterionOperation'
        removes = [{operation: {'remove': name}}
                   for key, name in live.items() if key not in keep]
        creates = [{operation: {'create': _held_criterion(resource, *key)}}
                   for key in create if key not in live]
        return removes + creates

    def _wanted_adgroup_criteria(self, cells):
        """``(kinds, keep, create)``: the kinds the changed cells hold, the
        ``(kind, value, negative)`` to end with, and those to create."""
        kinds, keep, create = set(), set(), []
        for column, value in cells.items():
            if column == AdGroupUpload.audiences:
                kinds.update(TARGETS)
                create += audience_tokens(value)
                continue
            if column in ADGROUP_PLACE_COLUMNS:
                kind = ADGROUP_PLACE_COLUMNS[column]
                wanted, unknown = self.criteria_ids(kind, value)
                if unknown:
                    raise ValueError(unknown_criteria_message(unknown))
                kinds.add(kind)
                create += [(kind, criterion_id, excluded)
                           for criterion_id, excluded in wanted]
                continue
            if names_sheet_list(column, value):
                raise ValueError(
                    f'{column.replace("_", " ").title()} "{value}" names '
                    'a list of the target sheet, which only a Create '
                    "reads. Use Google's own values, such as "
                    f'{"|".join(DEMOGRAPHICS[column][2][:2])}.')
            excluded = demographic_exclusions(column, value)
            kinds.add(column)
            create += [(column, item, True) for item in excluded]
            keep.update((column, item, False) for item
                        in DEMOGRAPHICS[column][2] if item not in excluded)
        keep.update(create)
        return kinds, keep, create

    def _targeting_setting(self, adgroup, value):
        """A live ad group's whole ``targetingSetting`` with its audience
        restriction made the cell's, or None when it already is."""
        mode = audience_mode(value)
        rows = self._search_rows(
            'SELECT ad_group.targeting_setting.target_restrictions '
            f'FROM ad_group WHERE ad_group.id = {adgroup}')
        if len(rows) != 1:
            raise ValueError('Could not read the ad group. Refresh the '
                             'account and try again.')
        setting = (rows[0].get('adGroup') or {}).get('targetingSetting')
        if live_audience_mode(setting) == mode:
            return None
        return audience_restrictions(
            mode, (setting or {}).get('targetRestrictions') or [])

    def add_campaign_criteria(self, campaign, cells, devices=()):
        """Post a new campaign's ``{kind: [(id, excluded)]}`` criteria or
        ``[(device, multiplier)]`` bids; returns Google's refusal or ''."""
        customer = self.client_customer_id.replace('-', '')
        operands = [_criterion(customer, campaign, kind, criterion_id,
                               excluded)
                    for kind, wanted in cells.items()
                    for criterion_id, excluded in wanted]
        operands += [_device_criterion(customer, campaign, device,
                                       multiplier)
                     for device, multiplier in devices]
        if not operands:
            return ''
        body = utl.response_body(
            self.mutate_service(CAMPAIGN_CRITERIA_SERVICE, operands))
        if body.get('error'):
            return (_failure_text(body['error'])
                    or 'Google Ads refused them.')
        return ''

    def shared_set_ids(self, value):
        """``(ids, unknown)`` for a Negative Keyword Lists cell: the
        account's enabled negative keyword lists the ``|``-separated
        names match, letter case aside, and the names matching none."""
        names = utl.split_list(value)
        if not names:
            return [], []
        rows = self._search_rows(
            'SELECT shared_set.id, shared_set.name FROM shared_set WHERE '
            "shared_set.type = 'NEGATIVE_KEYWORDS' AND "
            "shared_set.status = 'ENABLED'")
        known = {}
        for row in rows:
            shared = row.get('sharedSet') or {}
            known.setdefault(str(shared.get('name') or '').casefold(),
                             str(shared.get('id') or ''))
        ids = [known.get(name.casefold(), '') for name in names]
        return ([set_id for set_id in ids if set_id],
                [name for name, set_id in zip(names, ids) if not set_id])

    def add_campaign_shared_sets(self, campaign, set_ids):
        """Attach negative keyword lists to a new campaign.

        :returns: Google's refusal, or ``''``
        """
        if not set_ids:
            return ''
        customer = self.client_customer_id.replace('-', '')
        operands = [
            {'campaign': f'customers/{customer}/campaigns/{campaign}',
             'sharedSet': f'customers/{customer}/sharedSets/{set_id}'}
            for set_id in set_ids]
        body = utl.response_body(
            self.mutate_service(CAMPAIGN_SHARED_SET_SERVICE, operands))
        if body.get('error'):
            return (_failure_text(body['error'])
                    or 'Google Ads refused them.')
        return ''

    def _budget_update(self, platform_id, row, changes):
        """Keep the file's total-flight budget on the existing budget ID."""
        query = ('SELECT campaign_budget.resource_name, '
                 'campaign_budget.reference_count, campaign_budget.period '
                 f'FROM campaign WHERE campaign.id = {platform_id}')
        rows = self._search_rows(query)
        budget = rows[0].get('campaignBudget') if len(rows) == 1 else None
        if not budget or not budget.get('resourceName'):
            raise ValueError('Could not read the campaign budget. '
                             'Refresh the account and try again.')
        if str(budget.get('referenceCount')) != '1':
            raise ValueError('This campaign uses a shared or unverified '
                             'budget. Give it its own budget before editing.')
        period = budget.get('period')
        if period not in ('CUSTOM_PERIOD', 'DAILY'):
            raise ValueError('This campaign budget period is not supported.')
        values = {}
        if set(changes) & {'budget', 'startDate', 'endDate'}:
            if period == 'DAILY':
                values['amountMicros'] = campaign_daily_micros(row)
            elif 'budget' in changes:
                if is_per_day(row.get(CampaignUpload.budget_period)):
                    raise ValueError(DAY_AMOUNT_FOR_TOTAL)
                values['totalAmountMicros'] = _update_micros(row.get('budget'))
        if 'deliveryMethod' in changes:
            values['deliveryMethod'] = str(row['deliveryMethod'])
        if not values:
            return None
        return _update_operation(
            'campaignBudgetOperation', budget['resourceName'], values)

    def update_statuses(self, object_level, platform_ids, activate=True):
        """Set ENABLED/PAUSED on existing objects via a mutate update.
        Ad ids are the adGroupAds resource tail (``adgroupid~adid``).
        Returns one dict per id: {'platform_id', 'status'
        ('updated'|'failed'), 'error_code', 'error_message'}."""
        service = self.mutate_services_by_level.get(object_level)
        status = 'ENABLED' if activate else 'PAUSED'
        cid = str(self.client_customer_id or '').replace('-', '')
        results = []
        for pid in platform_ids:
            result = utl.new_update_result(pid)
            if not service:
                results.append(utl.fail_result(
                    result,
                    f'Unknown Google Ads level: {object_level}'))
                continue
            resource = f'customers/{cid}/{service}/{pid}'
            operand = {'resourceName': resource, 'status': status}
            try:
                r = self.mutate_service(
                    service, operand, operation='update',
                    update_mask='status')
                err = utl.response_body(r).get('error') or {}
                if err:
                    utl.fail_result(
                        result,
                        err.get('message')
                        or 'Unknown error from Google Ads',
                        err.get('code'))
            except Exception as e:
                utl.fail_result(result, e)
            results.append(result)
        return results

    def upload_creative(self, file_path):
        """Upload a local image as a Google Ads image asset
        (``assets:mutate``; the old ``MediaService`` is gone) and
        return its ids. Wire format unverified — validate on a real
        account before relying on it in live ad creation.
        """
        with open(file_path, 'rb') as f:
            data = base64.b64encode(f.read()).decode('ascii')
        operand = {'name': os.path.basename(file_path),
                   'type': 'IMAGE',
                   'imageAsset': {'data': data}}
        r = self.mutate_service('assets', operand)
        try:
            body = r.json() if r is not None else {}
        except (ValueError, AttributeError):
            body = {}
        if isinstance(body, list):
            body = body[0] if body else {}
        results = (body or {}).get('results') or []
        resource_name = results[0].get('resourceName') if results else None
        asset_id = (resource_name.rsplit('/', 1)[-1]
                    if resource_name else None)
        return {'mediaId': asset_id, 'referenceId': resource_name}

    def get_id_dict(self, service='campaign', parent=None, page_len=100,
                    fields=None, nest=None, selector_fields=True):
        if selector_fields:
            selector_fields = ['id', 'status']
        else:
            selector_fields = []
        for x in [fields, parent]:
            if x:
                selector_fields.extend(list(x.keys()))
        gaql_fields = ['{}.{}'.format(service, x) for x in selector_fields]
        base_query = f"SELECT {', '.join(gaql_fields)} FROM {service}"
        body = {
            "query": base_query,
        }
        r = self.request_report(body)
        resp_val = [x.capitalize() if idx != 0 else x for idx, x in
                    enumerate(service.split('_'))]
        resp_val = ''.join(resp_val)
        id_dict = {}
        results = r.json()
        if results:
            for x in r.json()[0]['results']:
                name_val = 'name'
                id_val = 'id'
                if name_val not in x[resp_val]:
                    name_val = 'resourceName'
                    id_val = name_val
                name = x[resp_val][name_val]
                cur_id = x[resp_val][id_val]
                id_dict[name] = {'id': cur_id, 'name': name}
                if parent:
                    parent_key = list(parent.keys())[0]
                    if parent_key not in x[resp_val]:
                        parent_key = [x.capitalize() if idx != 0 else x for
                                      idx, x in
                                      enumerate(parent_key.split('_'))]
                        parent_key = ''.join(parent_key)
                    parent_val = x[resp_val][parent_key]
                    id_dict[name]['parent'] = parent_val
        """
        while more_pages:

            id_dict = self.get_dict_from_page(id_dict, page,
                                              list(parent.values())[0],
                                              list(fields.values()), nest)
            start_index += page_len
            selector['paging']['startIndex'] = str(start_index)
            more_pages = start_index < int(page['totalNumEntries'])
        """
        return id_dict

    @staticmethod
    def get_dict_from_page(id_dict, page, parent, fields=None, nest=None):
        resp_fields = [parent]
        if fields:
            resp_fields += fields
        id_dict.update({x[nest]['id'] if nest else x['id']:
                       {'parent' if y == parent else y.replace('.', ''):
                        x[nest][y] if nest and y in x[nest] else x[y]
                        for y in resp_fields
                        if y in x or (nest and y in x[nest])}
                        for x in page['entries'] if 'entries'})
        return id_dict

    def set_budget(self, name, budget, start_date, end_date, total=False,
                   own=False, per_day=False):
        """Create a campaign's budget: daily over the flight, one custom
        period with ``total``, or ``per_day`` as given; unshared when
        ``own``."""
        if total:
            amount = {'totalAmountMicros': _update_micros(budget),
                      'period': 'CUSTOM_PERIOD'}
        elif per_day:
            amount = {'amountMicros': _update_micros(budget)}
        else:
            start = dt.datetime.strptime(start_date, "%Y-%m-%d").date()
            end = dt.datetime.strptime(end_date, "%Y-%m-%d").date()
            total_days = (end - start).days + 1
            amount = {'amountMicros': int(budget / total_days * 1000000)}
        name = '{}-{}'.format(name, uuid.uuid4())
        budget_body = {'name': '{}-{}'.format(name, uuid.uuid4()), **amount}
        if own:
            budget_body['explicitlyShared'] = False
        r = self.mutate_service('campaignBudgets', budget_body)
        budget_id = r.json()['results'][0]['resourceName']
        return budget_id

    live_queries = {
        'Campaign': ('campaign', 'campaign.id', None, 'campaign', None),
        'Adset': ('ad_group', 'ad_group.id', 'campaign.id', 'adGroup',
                  'campaign.id'),
        'Ad': ('ad_group_ad', 'ad_group_ad.ad.id', 'ad_group.id',
               'adGroupAd.ad', 'adGroup.id'),
    }

    def list_recent(self, level, limit=25, parent_ids=None):
        """The account's ``level`` objects for the copy-from-account
        picker, newest id first: GAQL exposes no change time on these
        resources, so the rows carry no stamps."""
        if level not in self.live_queries:
            return []
        resource, order, parent_filter, prefix, parent_key = (
            self.live_queries[level])
        clauses = [f"{resource}.status != 'REMOVED'"]
        if parent_ids and parent_filter:
            ids = [str(x).strip() for x in parent_ids
                   if str(x).strip().isdigit()]
            if not ids:
                return []
            clauses.append(f"{parent_filter} IN ({', '.join(ids)})")
        query = (f"SELECT {', '.join(LIVE_UPLOADS[level].live_fields)} "
                 f"FROM {resource} WHERE {' AND '.join(clauses)} "
                 f"ORDER BY {order} DESC LIMIT {int(limit)}")
        try:
            batches = self.request_report({'query': query}).json()
        except (ValueError, AttributeError):
            batches = []
        if isinstance(batches, dict):
            batches = [batches]
        found = [row for batch in batches or [] if isinstance(batch, dict)
                 for row in batch.get('results') or []]
        return utl.recent_rows(found, limit, id_key=f'{prefix}.id',
                               name_key=f'{prefix}.name',
                               parent_key=parent_key)

    def get_campaign_id_dict(self):
        # parent = {'BaseCampaignId': 'baseCampaignId'}
        fields = {'name': 'name'}
        cam_dict = self.get_id_dict(service='campaign', fields=fields)
        return cam_dict

    def get_adgroup_id_dict(self):
        parent = {'campaign': 'campaign'}
        fields = {'name': 'name'}
        ag_dict = self.get_id_dict(service='ad_group', fields=fields,
                                   parent=parent)
        return ag_dict

    def get_ad_dict(self):
        parent = {'ad_group': 'ad_group'}
        fields = [
            'ad.display_url', 'ad.final_urls',
            'ad.tracking_url_template',
            'ad.expanded_text_ad.headline_part1',
            'ad.expanded_text_ad.headline_part2',
            'ad.expanded_text_ad.headline_part3',
            'ad.expanded_text_ad.description',
            'ad.expanded_text_ad.description2']
        fields = {x: x for x in fields}
        ad_dict = self.get_id_dict(service='ad_group_ad', parent=parent,
                                   fields=fields, selector_fields=False)
        return ad_dict

    def set_id_dict(self, aw_object='all'):
        if aw_object in ['campaign', 'adgroup', 'ad', 'all']:
            self.cam_dict = self.get_campaign_id_dict()
        if aw_object in ['adgroup', 'ad', 'all']:
            self.ag_dict = self.get_adgroup_id_dict()
        if aw_object in ['ad', 'all']:
            self.ad_dict = self.get_ad_dict()

    @staticmethod
    def get_id(dict_o, match, dict_two=None, match_two=None, parent_id=None):
        id_list = []
        for k, v in dict_o.items():
            if v['name'] == match:
                if not parent_id or (parent_id and v['parent']):
                    id_list.append(v['id'])
        if dict_two is not None:
            id_list = [k for k, v in dict_two.items() if v['name'] == match_two
                       and v['parent'] == id_list[0]]
        return id_list

    def check_exists(self, name, aw_object, object_dict, parent_id=None):
        if not object_dict:
            self.set_id_dict(aw_object)
        if self.get_id(object_dict, name, parent_id):
            logging.warning('{} already in account.  '
                            'This {} was not uploaded.'.format(name, aw_object))
            return True

    def create_campaign(self, campaign, service='campaigns'):
        budget_id = self.set_budget(campaign.name, campaign.budget,
                                    campaign.startDate, campaign.endDate,
                                    **campaign.budget_options())
        campaign.cam_dict['campaignBudget'] = budget_id
        campaigns = self.mutate_service(service, campaign.cam_dict)
        return campaigns

    def create_adgroup(self, ag, service='adGroups'):
        """Create an ad group and its criteria, returning the create response."""
        ag.target_dict = expand_match_types(
            ag.target_dict, ag.keyword_match_types)
        ad_groups = self.mutate_service(service, ag.ag_dict)
        rows = utl.response_body(ad_groups).get('results') or [{}]
        resource_name = (rows[0] or {}).get('resourceName')
        if resource_name:
            ag.id = resource_name.rsplit('/', 1)[-1]
        if ag.id and (ag.target_dict or ag.negative_target_dict):
            self.add_targets(ag)
        return ad_groups

    def criterion_operand(self, adgroup_resource, criterion, negative=False):
        """One ``adGroupCriteria`` create operand for a keyword, audience
        or demographic value, or None for a sheet-list criterion."""
        if criterion.get('kind'):
            return _held_criterion(adgroup_resource, criterion['kind'],
                                   criterion['value'], negative)
        if criterion.get('xsi_type') != KEYWORD_XSI:
            logging.warning('%s criteria are not ported to the REST client; '
                            'skipped.', criterion.get('xsi_type'))
            return None
        flag = {'negative': True} if negative else {'status': 'ENABLED'}
        return {'adGroup': adgroup_resource, **flag,
                'keyword': {'text': criterion['text'],
                            'matchType': criterion['matchType']}}

    def add_targets(self, ag, service=AG_CRITERIA_SERVICE):
        """Post an ad group's criteria in partial-failure chunks, marking
        ``ag.criteria_refused`` when Google refuses any."""
        cid = self.client_customer_id.replace('-', '')
        resource = 'customers/{}/adGroups/{}'.format(cid, ag.id)
        operands = [
            op for negative, criteria in (
                (False, ag.target_dict or []),
                (True, ag.negative_target_dict or []))
            for criterion in criteria
            if (op := self.criterion_operand(resource, criterion, negative))]
        responses = []
        for start in range(0, len(operands), CRITERIA_BATCH):
            chunk = operands[start:start + CRITERIA_BATCH]
            r = self.mutate_service(service, chunk, partial_failure=True)
            body = utl.response_body(r)
            failed = body.get('partialFailureError') or body.get('error')
            if failed:
                logging.warning('Ad group %s criteria partly refused: %s',
                                ag.id, failed)
                ag.criteria_refused = True
            responses.append(r)
        return responses

    def create_ad(self, ad, operations=None):
        """Create an ad alone, or after its asset ``operations`` in one
        all-or-nothing ``googleAds:mutate``."""
        if operations is None:
            return self.mutate_service('adGroupAds', ad.operand)
        headers = self.get_client()
        r = self.client.post(
            self.get_report_url('/googleAds:mutate'), headers=headers,
            json={'mutateOperations': [
                *operations, {'adGroupAdOperation': {'create': ad.operand}}],
                'partialFailure': False})
        if 'error' in utl.response_body(r):
            logging.warning('Could not upload: %s', utl.response_body(r))
        return r


class CampaignUpload(object):
    name = 'name'
    status = 'status'
    sd = 'startDate'
    ed = 'endDate'
    budget = 'budget'
    method = 'deliveryMethod'
    freq = 'frequencyCap'
    channel = 'advertisingChannelType'
    channel_sub = 'advertisingChannelSubType'
    network = 'networkSetting'
    strategy = 'biddingStrategy'
    settings = 'settings'
    language = 'language'
    location = 'location'
    platform = 'platform'
    geo_target_type = 'geoTargetType'
    negative_lists = 'negative_keyword_lists'
    device_bids = 'device_bid_adjustments'
    budget_period = 'budget_period'
    snapshot_cols = [status, sd, ed, budget, method, location, language,
                     device_bids, budget_period]
    live_fields = (
        'campaign.id', 'campaign.name', 'campaign.advertising_channel_type',
        'campaign.advertising_channel_sub_type',
        'campaign.bidding_strategy_type', 'campaign.frequency_caps',
        'campaign.network_settings.target_google_search',
        'campaign.network_settings.target_search_network',
        'campaign.network_settings.target_content_network',
        'campaign.network_settings.target_partner_search_network',
        'campaign.network_settings.target_youtube',
        'campaign.network_settings.target_google_tv_network',
        'campaign.tracking_url_template', 'campaign.final_url_suffix',
        'campaign_budget.delivery_method')

    @staticmethod
    def live_frequency(caps):
        """Every frequency cap as the ``cap|unit|level|length[|event]``
        cell ``Campaign.set_freq`` splits, ``;`` between caps."""
        cells = []
        for cap in caps or []:
            key = cap.get('key') or {}
            level = key.get('level') or ''
            event = key.get('eventType') or FREQ_EVENT_DEFAULT
            parts = [cap.get('cap', ''), key.get('timeUnit', ''),
                     'ADGROUP' if level == 'AD_GROUP' else level,
                     key.get('timeLength') or 1,
                     *([event] if event != FREQ_EVENT_DEFAULT else [])]
            cells.append('|'.join(str(part) for part in parts))
        return FREQ_CAP_SEP.join(cells)

    @staticmethod
    def settings_from_live(fields):
        """The live campaign's settings as level-file cells; name,
        status, budget, dates and any bid ceiling are not copied."""
        cu = CampaignUpload
        cam = fields.get('campaign') or {}
        networks = cam.get('networkSettings') or {}
        return utl.live_settings({
            cu.method: (fields.get('campaignBudget') or {}).get(
                'deliveryMethod'),
            cu.freq: cu.live_frequency(cam.get('frequencyCaps')),
            cu.channel: cam.get('advertisingChannelType'),
            cu.channel_sub: cam.get('advertisingChannelSubType'),
            cu.network: utl.join_list(n for n, on in networks.items() if on),
            cu.strategy: cam.get('biddingStrategyType')})

    @staticmethod
    def urls_from_live(fields):
        """The live campaign's links, read for reference, never copied."""
        return tracking_urls(fields.get('campaign') or {})

    def __init__(self, config_file=None):
        self.config_file = config_file
        self.config = None
        if self.config_file:
            self.load_config(self.config_file)

    def load_config(self, config_file='aw_campaign_upload.xlsx'):
        df = pd.read_excel(os.path.join(config_path, config_file))
        df = df.dropna(subset=[self.name])
        df = df.fillna('')
        df = self.apply_targets(df)
        date_cols = [self.sd, self.ed]
        df = utl.data_to_type(df, date_col=[self.sd, self.ed])
        for col in date_cols:
            df[col] = df[col].dt.strftime('%Y-%m-%d').fillna('')
        self.config = df.to_dict(orient='index')
        for k in self.config:
            for item in [self.network, self.strategy]:
                self.config[k][item] = self.config[k][item].split('|')
            self.config[k][self.freq] = [
                cap.split('|') for cap
                in str(self.config[k][self.freq]).split(FREQ_CAP_SEP)]

    def apply_targets(self, df):
        """Platform bid adjustments through the target sheet; Location and
        Language stay text, a token naming a sheet list becoming its
        entries."""
        targets = TargetConfig()
        expand = partial(expand_named_lists, sheet=targets.df)
        for col in (self.location, self.language):
            if col in df.columns:
                df[col] = df[col].map(expand)
        return targets.load_targets(df, [], bid_adjust_names=[self.platform])

    def set_campaign(self, campaign):
        cam = Campaign(self.config[campaign])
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
            if not result.pop('criteria_sent', False):
                for column in CRITERIA_COLUMNS:
                    result['pushed_values'].pop(column, None)
            results.append(result)
        logging.info('Campaigns finished uploading.')
        return results

    @staticmethod
    def existing_id(api, name):
        """The id of the account's campaign called ``name``, or ``''``."""
        if not api.cam_dict:
            api.set_id_dict('campaign')
        found = AwApi.get_id(api.cam_dict, name)
        return str(found[0]) if found else ''

    def upload_campaign(self, api, campaign_id):
        """Create one campaign and its criteria, or skip a name the
        account already has."""
        result = utl.new_result(
            'Campaign', self.config[campaign_id].get(self.name), 'Adwords')
        existing = self.existing_id(api, result['source_name'])
        if existing:
            logging.warning('{} already in account.  This was not '
                            'uploaded.'.format(result['source_name']))
            result['platform_id'] = existing
            result['status'] = 'skipped_exists'
            return result
        try:
            campaign = self.set_campaign(campaign_id)
        except ValueError as exc:
            return utl.fail_result(result, exc)
        demand_gen = is_demand_gen(campaign.advertisingChannelType)
        if demand_gen and any(criteria_tokens(getattr(campaign, kind, ''))
                              for kind in CRITERIA_KINDS):
            return utl.fail_result(result, DEMAND_GEN_CAMPAIGN_PLACES)
        try:
            devices = device_bids(getattr(campaign, self.device_bids, ''))
            cells = {kind: api.criteria_ids(kind, getattr(campaign, kind, ''))
                     for kind in CRITERIA_KINDS if not demand_gen}
            set_ids, no_list = api.shared_set_ids(
                getattr(campaign, self.negative_lists, ''))
        except (ValueError, requests.RequestException) as exc:
            return utl.fail_result(result, exc)
        unknown = [name for _, missing in cells.values() for name in missing]
        if unknown:
            result['status'] = 'skipped_dep_missing'
            result['error_message'] = unknown_criteria_message(unknown)
            return result
        if no_list:
            result['status'] = 'skipped_dep_missing'
            result['error_message'] = (
                'This Google Ads account has no negative keyword list '
                f'named {", ".join(no_list)}. Use the name from Shared '
                'library > Exclusion lists, or clear it from Negative '
                'Keyword Lists on the Campaign tab.')
            return result
        try:
            campaign_daily_micros(self.config[campaign_id])
        except ValueError as exc:
            return utl.fail_result(result, exc)
        r = api.create_campaign(campaign)
        _populate_aw_result(result, r)
        if result['status'] != 'created':
            return result
        refused = api.add_campaign_criteria(
            result['platform_id'],
            {kind: wanted for kind, (wanted, _) in cells.items()})
        if refused:
            return utl.fail_result(result, (
                'Google Ads created the campaign but refused its locations '
                f'and languages: {refused} Run Campaign again, then set them '
                'with Edit live objects.'))
        refused = api.add_campaign_criteria(
            result['platform_id'], {}, devices)
        if refused:
            return utl.fail_result(result, (
                'Google Ads created the campaign with its locations and '
                f'languages but refused its device bid adjustments: {refused} '
                'Run Campaign again, then set them with Edit live objects.'))
        result['criteria_sent'] = True
        refused = api.add_campaign_shared_sets(result['platform_id'], set_ids)
        if refused:
            return utl.fail_result(result, (
                'Google Ads created the campaign but refused its negative '
                f'keyword lists: {refused} Attach them in Google Ads.'))
        return result


class Campaign(object):
    __slots__ = ['name', 'status', 'startDate', 'endDate', 'budget',
                 'deliveryMethod', 'frequencyCap', 'advertisingChannelType',
                 'advertisingChannelSubType', 'networkSetting',
                 'biddingStrategy', 'settings', 'id', 'cam_dict', 'location',
                 'language', 'platform', 'target_dict', 'negative_target_dict',
                 'bid_dict', 'geoTargetType', 'negative_keyword_lists',
                 'device_bid_adjustments', 'budget_period']

    def __init__(self, cam_dict):
        for k in cam_dict:
            setattr(self, k, cam_dict[k])
        self.frequencyCap = self.set_freq(self.frequencyCap)
        self.budget_options()
        if self.is_demand_gen():
            self.networkSetting = None
            self.biddingStrategy = demand_gen_bidding(self.biddingStrategy)
        else:
            self.networkSetting = self.set_net(self.networkSetting)
            self.biddingStrategy = self.set_strat(self.biddingStrategy)
        self.cam_dict = self.create_cam_dict()

    def is_demand_gen(self):
        """Whether the row is a Demand Gen campaign."""
        return is_demand_gen(getattr(self, 'advertisingChannelType', ''))

    def budget_options(self):
        """``AwApi.set_budget`` options, shared only for a budget spread
        over the flight outside Demand Gen."""
        value = getattr(self, 'budget_period', '')
        period = _enum_word(cell_text(value))
        if period and period not in BUDGET_PERIODS:
            raise ValueError(
                f'Budget Period "{value}" is not one Google Ads takes. Use '
                f'{", ".join(BUDGET_PERIODS)}, or leave it blank for '
                'daily.')
        total, per_day = period == TOTAL_BUDGET, period == PER_DAY_BUDGET
        return {'total': total, 'per_day': per_day,
                'own': total or per_day or self.is_demand_gen()}

    def create_cam_dict(self):
        """Build a v24 campaign with flight times and its political
        declaration; Demand Gen sends no network settings."""
        ad_channel_type = (self.advertisingChannelType
                           if self.advertisingChannelType else 'SEARCH')
        cam_dict = {
            'name': '{}'.format(self.name),
            'status': '{}'.format(self.status),
            'advertisingChannelType': '{}'.format(ad_channel_type),
            'networkSettings': self.networkSetting,
            'containsEuPoliticalAdvertising': EU_POLITICAL_DEFAULT,
        }
        if self.networkSetting is None:
            cam_dict.pop('networkSettings')
        start, end = cell_text(self.startDate), cell_text(self.endDate)
        if start:
            cam_dict['startDateTime'] = _update_date(start)
        if end:
            cam_dict['endDateTime'] = _update_date(end, end=True)
        reach = geo_target_type(getattr(self, 'geoTargetType', ''))
        if reach:
            cam_dict['geoTargetTypeSetting'] = {
                'positiveGeoTargetType': reach}
        params = [(self.settings, 'settings'),
                  (self.frequencyCap, 'frequencyCaps', 'dict'),
                  (self.advertisingChannelSubType, 'advertisingChannelSubType')]
        for param in params:
            if param[0]:
                if len(param) == 3:
                    cam_dict[param[1]] = param[0]
                else:
                    cam_dict[param[1]] = '{}'.format(param[0])
        for k, v in self.biddingStrategy.items():
            cam_dict[k] = v
        return cam_dict

    @staticmethod
    def set_freq(freq):
        """The campaign's ``frequencyCaps`` from each cap's ``|`` parts, or
        one cap's parts alone; a blank cell sets none."""
        caps = freq if freq and isinstance(freq[0], list) else [freq or []]
        return [frequency_cap(parts) for parts in caps if any(parts)]

    def set_net(self, network):
        """
        Takes the network settings list and creates the dictionary for upload

        https://developers.google.com/google-ads/api/reference/rpc/v24/Campaign#network_settings

        :param network: List of values for network settings
        :return: The dict accepted to upload
        """
        google_search = 'targetGoogleSearch'
        keys = [google_search, 'targetSearchNetwork',
                'targetContentNetwork', 'targetPartnerSearchNetwork',
                'targetYoutube', 'targetGoogleTvNetwork']
        net_dict = {}
        for key in keys:
            net_dict[key] = 'false'
        is_search = (not self.advertisingChannelType or
                     self.advertisingChannelType == 'SEARCH')
        if is_search:
            network.append(google_search)
        if network:
            for net in network:
                if net:
                    net_dict[net] = 'true'
        return net_dict

    @staticmethod
    def set_strat(strategy):
        """
        Takes the strategy list and creates the dictionary for upload
        https://developers.google.com/google-ads/api/reference/rpc/v24/Campaign#bidding_strategy

        :param strategy: List of values for strategies
        :return: The dict accepted to upload
        """
        strategy_key = strategy[0]
        if '_' in strategy_key:
            strategy_list = strategy_key.split('_')
            strategy_list = [x.lower() if idx == 0 else x.capitalize()
                             for idx, x in enumerate(strategy_list)]
            strategy_key = ''.join(strategy_list)
        strategy_value = {}
        if len(strategy) > 1:
            value_key = 'cpcBidCeilingMicros'
            strategy_value = {value_key: strategy[1]}
        strategy = {strategy_key: strategy_value}
        return strategy


class AdGroupUpload(object):
    name = 'name'
    cam_name = 'campaign_name'
    status = 'status'
    bid_type = 'bid_type'
    bid_val = 'bid'
    age_range = 'age_range'
    gender = 'gender'
    keyword = 'keyword'
    negative_keyword = 'negative_keyword'
    topic = 'topic'
    placement = 'placement'
    affinity = 'affinity'
    in_market = 'in_market'
    match_types = 'keyword_match_types'
    audiences = 'audience_targets'
    income_range = 'income_range'
    parental_status = 'parental_status'
    audience_mode = 'audience_mode'
    locations = 'adgroup_location'
    languages = 'adgroup_language'
    channels = 'channel_controls'
    snapshot_cols = [status, bid_type, bid_val, audiences, age_range,
                     gender, income_range, parental_status, audience_mode,
                     locations, languages, channels]
    live_bid_types = ('cpcBidMicros', 'cpmBidMicros', 'cpvBidMicros')
    live_fields = ('ad_group.id', 'ad_group.name', 'ad_group.cpc_bid_micros',
                   'ad_group.cpm_bid_micros', 'ad_group.cpv_bid_micros',
                   'ad_group.tracking_url_template',
                   'ad_group.final_url_suffix',
                   'ad_group.targeting_setting.target_restrictions',
                   'campaign.id')

    @staticmethod
    def settings_from_live(fields):
        """The live ad group's ``bid_type`` and ``audience_mode`` cells;
        criteria live on a resource this read does not query."""
        agu = AdGroupUpload
        group = fields.get('adGroup') or {}
        bid_type = next((key for key in agu.live_bid_types
                         if group.get(key)), '')
        return utl.live_settings({
            agu.bid_type: bid_type,
            agu.audience_mode: live_audience_mode(
                group.get('targetingSetting'))})

    @staticmethod
    def urls_from_live(fields):
        """The live ad group's links, read for reference, never copied."""
        return tracking_urls(fields.get('adGroup') or {})

    def __init__(self, config_file=None):
        self.config_file = config_file
        self.config = None
        self.sheet_lists = ()
        if self.config_file:
            self.load_config(self.config_file)

    def load_config(self, config_file='aw_adgroup_upload.xlsx'):
        df = pd.read_excel(os.path.join(config_path, config_file))
        df = df.dropna(subset=[self.name])
        df = df.fillna('')
        df = self.apply_targets(df)
        self.config = df.to_dict(orient='index')

    def bar_split(self, df):
        for col in [self.age_range, self.gender]:
            df[col] = df[col].str.split('|')
        return df

    def apply_targets(self, df):
        """Resolve the cells that name lists of the target sheet, keeping
        age and gender cells of Google's own values out of the lookup."""
        targets = [self.keyword, self.placement, self.topic, self.affinity,
                   self.in_market]
        negative_targets = [self.age_range, self.gender]
        config = TargetConfig()
        self.sheet_lists = tuple(
            str(column) for column in getattr(config.df, 'columns', ()))
        expand = partial(expand_named_lists, sheet=config.df)
        for column in ADGROUP_PLACE_COLUMNS:
            if column in df.columns:
                df[column] = df[column].map(expand)
        typed = {column: df[column].copy() for column in negative_targets}
        for column, cells in typed.items():
            df[column] = [
                cell if names_sheet_list(column, cell, self.sheet_lists)
                else '' for cell in cells]
        df = config.load_targets(df, targets, negative_targets)
        for column, cells in typed.items():
            df[column] = cells
        return df

    def set_adgroup(self, adgroup_id):
        """The row's ad group with its audience and demographic criteria
        beside the sheet-list ones ``load_config`` resolved."""
        row = self.config[adgroup_id]
        ag = AdGroup(row)
        targeted, excluded = held_criteria(row, self.sheet_lists)
        ag.target_dict = [*(ag.target_dict or []), *targeted]
        ag.negative_target_dict = [*(ag.negative_target_dict or []),
                                   *excluded]
        return ag

    def upload_all_adgroups(self, api):
        tot_ag = str(len(self.config))
        results = []
        for idx, ag_id in enumerate(self.config):
            logging.info('Uploading adgroup {} of {}.'.format(idx + 1, tot_ag))
            result = self.upload_adgroup(api, ag_id)
            result['pushed_values'] = utl.snapshot_values(
                self.config[ag_id], self.snapshot_cols)
            if not result.pop('criteria_sent', False):
                for column in ADGROUP_CRITERIA_COLUMNS:
                    result['pushed_values'].pop(column, None)
            results.append(result)
        logging.info('{} adgroups uploaded.'.format(tot_ag))
        return results

    def upload_adgroup(self, api, ag_id):
        """Create one ad group and its criteria; ``criteria_sent`` on the
        result says Google took every criterion."""
        result = utl.new_result(
            'Adset', self.config[ag_id].get(self.name), 'Adwords')
        try:
            ag = self.set_adgroup(ag_id)
        except ValueError as exc:
            return utl.fail_result(result, exc)
        logging.info('Adgroup name: {}'.format(ag.name))
        if ag.check_exists(api):
            existing = api.get_id(api.ag_dict, ag.name)
            if existing:
                result['platform_id'] = str(existing[0])
            result['status'] = 'skipped_exists'
            return result
        try:
            unknown = self.place_demand_gen(api, ag)
        except (ValueError, requests.RequestException) as exc:
            return utl.fail_result(result, exc)
        if unknown:
            result['status'] = 'skipped_dep_missing'
            result['error_message'] = unknown_criteria_message(unknown)
            return result
        r = api.create_adgroup(ag)
        _populate_aw_result(result, r)
        result['criteria_sent'] = (result['status'] == 'created'
                                   and not ag.criteria_refused)
        return result

    @staticmethod
    def place_demand_gen(api, ag):
        """Fit ``ag`` to a Demand Gen campaign's channels and own places,
        returning the place names Google lacks; elsewhere those are blank."""
        cells = {kind: getattr(ag, column, '')
                 for column, kind in ADGROUP_PLACE_COLUMNS.items()}
        controls = channel_controls(getattr(ag, AdGroupUpload.channels, ''))
        demand_gen_only = controls or any(map(criteria_tokens,
                                              cells.values()))
        mode = audience_mode(ag.audience_mode)
        if not (demand_gen_only or mode):
            return []
        if _last_id(ag.parent) not in api.demand_gen_campaigns():
            if demand_gen_only:
                raise ValueError(DEMAND_GEN_ONLY_CELLS)
            return []
        if mode == 'OBSERVATION':
            raise ValueError(DEMAND_GEN_OBSERVATION)
        ag.ag_dict.pop('targetingSetting', None)
        if controls:
            ag.ag_dict['demandGenAdGroupSettings'] = controls
        targeted = list(ag.target_dict or [])
        excluded = list(ag.negative_target_dict or [])
        unknown = []
        for kind, value in cells.items():
            wanted, missing = api.criteria_ids(kind, value)
            unknown += missing
            for criterion_id, negative in wanted:
                (excluded if negative else targeted).append(
                    {'kind': kind, 'value': criterion_id})
        ag.target_dict, ag.negative_target_dict = targeted, excluded
        return unknown


class TargetConfig(object):
    def __init__(self, target_file='aw_target_upload.xlsx', df=None):
        self.target_file = target_file
        self.df = df
        self.file_path = os.path.join(config_path, 'target')
        self.target_dict = {
            AdGroupUpload.keyword: {
                'fnc': Target.format_keywords,
                'api_name': 'Keyword'},
            AdGroupUpload.placement: {
                'fnc': Target.format_placement,
                'api_name': 'Placement', 'api_id': 'url'},
            AdGroupUpload.topic: {
                'map_file': 'aw_verticals.csv',
                'api_name': 'Vertical',
                'api_id': 'verticalId'},
            AdGroupUpload.affinity: {
                'map_file': 'aw_affinity.csv',
                'api_name': 'CriterionUserInterest',
                'api_id': 'userInterestId'},
            AdGroupUpload.in_market: {
                'map_file': 'aw_inmarket.csv',
                'api_name': 'CriterionUserInterest',
                'api_id': 'userInterestId'},
            AdGroupUpload.age_range: {
                'map_file': 'aw_ages.csv',
                'map_name': 'Age range',
                'api_name': 'AgeRange'},
            AdGroupUpload.gender: {
                'map_file': 'aw_genders.csv',
                'map_name': 'Gender',
                'api_name': 'Gender'},
            CampaignUpload.language: {
                'map_file': 'aw_languagecodes.csv',
                'map_name': 'Language name',
                'api_name': 'Language'},
            CampaignUpload.location: {
                'map_file': 'aw_locations.csv',
                'map_name': 'Canonical Name',
                'map_id': 'Criteria ID',
                'api_name': 'Location'},
            CampaignUpload.platform: {
                'map_file': 'aw_platforms.csv',
                'map_name': 'Platform name',
                'api_name': 'Platform'}}
        if self.target_file:
            self.load_file()

    def load_file(self):
        """The named target sets; none when the sheet is missing, as on an
        uploader built from the base template."""
        path = os.path.join(config_path, self.target_file)
        if not os.path.exists(path):
            self.df = pd.DataFrame()
            return
        self.df = pd.read_excel(path)
        self.df = self.df.fillna('')

    def load_targets(self, upload_df, target_names, negative_target_names=None,
                     bid_adjust_names=None):
        """Each target column's cells as criteria, combined into
        ``target_dict`` and ``negative_target_dict``, inline negatives
        included."""
        if not negative_target_names:
            negative_target_names = []
        if not bid_adjust_names:
            bid_adjust_names = []
        for target_name in (target_names + negative_target_names +
                            bid_adjust_names):
            params = self.target_dict[target_name]
            target = Target(target_name, target_dict=params, df=self.df)
            upload_df = target.format_target(upload_df)
        negatives = AdGroupUpload.negative_keyword
        if (negatives in upload_df.columns
                and negatives not in negative_target_names):
            negative_target_names = negative_target_names + [negatives]
        upload_df = self.combine_target(upload_df, target_names, 'target_dict')
        upload_df = self.combine_target(upload_df, negative_target_names,
                                        'negative_target_dict')
        upload_df = self.combine_target(upload_df, bid_adjust_names, 'bid_dict')
        return upload_df

    @staticmethod
    def combine_target(upload_df, target_names, col_name):
        upload_df[col_name] = np.empty((len(upload_df), 0)).tolist()
        for target_name in target_names:
            upload_df.apply(lambda x: x[col_name].extend(x[target_name])
                            if str(x[target_name]) != 'nan'
                            else x[col_name], axis=1)
        return upload_df


class Target(object):
    def __init__(self, target_type, fnc=None, map_file=None, df=None,
                 map_id='Criterion ID', map_name='Category', api_id='id',
                 api_name=None, target_file=None, target_dict=None):
        self.target_file = target_file
        self.target_type = target_type
        self.fnc = fnc
        self.map_file = map_file
        self.map_id = map_id
        self.map_name = map_name
        self.api_id = api_id
        self.api_name = api_name
        self.df = df
        self.target_dict = target_dict
        if self.target_dict:
            for k in self.target_dict:
                setattr(self, k, self.target_dict[k])
        if self.map_file:
            self.map_file = os.path.join(config_path, 'target', self.map_file)
        if not self.fnc:
            self.fnc = self.format_vertical
        if self.target_file:
            self.df = self.load_target_file()

    def load_target_file(self):
        self.df = pd.read_excel(os.path.join(config_path, self.target_file))
        self.df = self.df.fillna('')
        return self.df

    def format_target(self, df):
        """Replace each target cell with its criteria; inline keyword
        negatives land in ``AdGroupUpload.negative_keyword``."""
        cols = list(set([x for x in df[self.target_type].tolist() if x]))
        inline = [x for x in cols if self.target_type == AdGroupUpload.keyword
                  and is_inline_keywords(x)]
        named = [x for x in cols if x not in inline]
        unknown = [x for x in named if self.df is None
                   or x not in self.df.columns]
        if unknown:
            label = str(self.target_type).replace('_', ' ')
            raise ValueError(
                f'The {label} cell names target lists this uploader does '
                f'not have: {", ".join(map(str, unknown))}. Type keywords '
                'into the cell instead, starting it with kw::, or add the '
                'lists to aw_target_upload.xlsx.')
        target_map = {}
        if named:
            if self.map_file:
                self.df = self.map_cols(self.df, cols=named,
                                        map_file=self.map_file,
                                        id_col=self.map_id,
                                        val_col=self.map_name)
            target_map = self.format_map(self.fnc(self.df, cols=named))
        negatives = {}
        for cell in inline:
            target_map[cell], negatives[cell] = parse_inline_keywords(cell)
        if inline:
            df[AdGroupUpload.negative_keyword] = df[self.target_type].map(
                lambda cell: negatives.get(cell, []))
        df[self.target_type] = df[self.target_type].map(target_map)
        return df

    def format_map(self, target_map):
        for t in target_map:
            if self.target_type == AdGroupUpload.keyword:
                target_map[t] = [{'xsi_type': self.api_name,
                                  'matchType': x[0], 'text': x[1]}
                                 for x in target_map[t] if x and x != ['']]
            else:
                target_map[t] = [{'xsi_type': self.api_name, self.api_id: x}
                                 for x in target_map[t] if x and x != ['']]
        return target_map

    @staticmethod
    def format_keywords(df, cols):
        for col in cols:
            df[col] = 'BROAD|' + df[col]
            for kw_t in [('[', 'EXACT|'), ('"', 'PHRASE|')]:
                df[col] = np.where(df[col].str.contains(kw_t[0], regex=False),
                                   df[col].str.replace('BROAD|', kw_t[1],
                                                       regex=False), df[col])
            for r in ['[', ']', '"']:
                df[col] = df[col].str.replace(r, '', regex=False)
            df[col] = df[col].replace('BROAD|', '', regex=False)
            df[col] = df[col].str.split('|')
        keyword_config = df[cols].to_dict(orient='list')
        return keyword_config

    @staticmethod
    def map_cols(df, cols, map_file, id_col, val_col):
        vdf = pd.read_csv(map_file)
        vdf = vdf[[val_col, id_col]].set_index(val_col)
        vdf = vdf.to_dict(orient='dict')[id_col]
        for col in cols:
            df[col] = df[col].map(vdf)
        return df

    @staticmethod
    def format_vertical(df, cols):
        vertical_config = df[cols].to_dict(orient='list')
        vertical_config = {x: [int(y) for y in vertical_config[x]
                               if str(y) != 'nan'] for x in vertical_config}
        return vertical_config

    @staticmethod
    def format_placement(df, cols):
        placement_config = df[cols].to_dict(orient='list')
        return placement_config


class AdGroup(object):
    __slots__ = ['name', 'campaign_name', 'status', 'bid_type', 'bid',
                 'keyword', 'topic', 'placement', 'ag_dict', 'target_dict',
                 'negative_target_dict', 'id', 'cid', 'operand', 'parent',
                 'age_range', 'gender', 'affinity', 'in_market', 'bid_dict',
                 'negative_keyword', 'keyword_match_types',
                 'audience_targets', 'income_range', 'parental_status',
                 'audience_mode', 'criteria_refused', 'adgroup_location',
                 'adgroup_language', 'channel_controls']

    def __init__(self, ag_dict):
        self.name = None
        self.campaign_name = None
        self.status = None
        self.bid_type = None
        self.bid = None
        self.age_range = None
        self.gender = None
        for attr in ('audience_targets', 'income_range', 'parental_status',
                     'audience_mode', 'adgroup_location', 'adgroup_language',
                     'channel_controls'):
            setattr(self, attr, None)
        self.criteria_refused = False
        self.keyword = None
        self.negative_keyword = None
        self.topic = None
        self.placement = None
        self.affinity = None
        self.in_market = None
        self.keyword_match_types = None
        self.ag_dict = None
        self.target_dict = None
        self.negative_target_dict = None
        self.bid_dict = None
        self.id = None
        self.cid = None
        self.operand = None
        self.parent = None
        for k in ag_dict:
            setattr(self, k, ag_dict[k])
        self.ag_dict = self.create_adgroup_dict()
        if self.parent:
            self.set_operand()

    def create_adgroup_dict(self):
        """The ``AdGroup`` to create, its bid in whole micros and any
        Audience Mode as the audience restriction alone."""
        if not self.bid_type:
            self.bid_type = 'cpcBidMicros'
        ag_dict = {'name': '{}'.format(self.name),
                   'status': '{}'.format(self.status)}
        if bid := cell_text(self.bid):
            ag_dict[self.bid_type] = _update_micros(bid)
        if mode := audience_mode(self.audience_mode):
            ag_dict['targetingSetting'] = audience_restrictions(mode)
        return ag_dict

    def check_exists(self, api):
        self.set_operand(api)
        ag_id = api.get_id(api.cam_dict, self.campaign_name,
                           api.ag_dict, self.name)
        if ag_id:
            logging.warning('{} already in account.  '
                            'This was not uploaded.'.format(self.name))
            return True

    def set_parent(self, api):
        if not api.ag_dict:
            api.set_id_dict('adgroup')
        parent_list = api.get_id(api.cam_dict, self.campaign_name)
        if len(parent_list) == 0:
            logging.warning('Campaign {} not in account.  Could not upload '
                            'ad group'.format(self.campaign_name))
        cid = api.client_customer_id.replace('-', '')
        parent = 'customers/{}/campaigns/{}'.format(cid, parent_list[0])
        self.parent = parent

    def set_operand(self, api=None):
        if api:
            self.set_parent(api)
        self.operand = self.ag_dict
        self.operand['campaign'] = '{}'.format(self.parent)


class AdUpload(object):
    ag_name = 'ad_group_name'
    cam_name = 'campaign_name'
    name = 'name'
    type = 'AdType'
    headline1 = 'headlinePart1'
    headline2 = 'headlinePart2'
    headline3 = 'headlinePart3'
    description = 'description'
    description2 = 'description2'
    business_name = 'businessName'
    final_url = 'finalUrls'
    track_url = 'trackingUrlTemplate'
    final_url_suffix = 'finalUrlSuffix'
    display_url = 'displayUrl'
    marketing_image = 'marketingImage'
    image = 'image'
    extra_headlines = 'extra_headlines'
    extra_descriptions = 'extra_descriptions'
    videos = 'videos'
    long_headlines = 'long_headlines'
    call_to_action = 'call_to_action_text'
    breadcrumb1 = 'breadcrumb1'
    breadcrumb2 = 'breadcrumb2'
    logo_images = 'logo_images'
    companion_banner = 'companion_banner'
    marketing_images = 'marketing_images'
    square_images = 'square_marketing_images'
    portrait_images = 'portrait_marketing_images'
    tall_portrait_images = 'tall_portrait_marketing_images'
    pins = 'pins'
    snapshot_cols = [type, headline1, headline2, headline3, description,
                     description2, final_url, display_url, track_url,
                     final_url_suffix, extra_headlines, extra_descriptions,
                     business_name, videos, long_headlines, call_to_action,
                     breadcrumb1, breadcrumb2, logo_images, companion_banner,
                     marketing_images, square_images, portrait_images,
                     tall_portrait_images, pins]
    live_fields = ('ad_group_ad.ad.id', 'ad_group_ad.ad.name',
                   'ad_group_ad.ad.type', 'ad_group_ad.ad.final_urls',
                   'ad_group_ad.ad.tracking_url_template',
                   'ad_group_ad.ad.final_url_suffix', 'ad_group.id')

    @staticmethod
    def settings_from_live(fields):
        """The live ad's type as ``Ad`` spells ``AdType``, blank for a
        type the uploader cannot build."""
        ad = (fields.get('adGroupAd') or {}).get('ad') or {}
        return utl.live_settings(
            {AdUpload.type: AD_TYPE_CELLS.get(ad.get('type'))})

    @staticmethod
    def urls_from_live(fields):
        """The live ad's links, read for reference, never copied."""
        ad = (fields.get('adGroupAd') or {}).get('ad') or {}
        return dict(utl.live_settings(
            {'landing': utl.join_list(ad.get('finalUrls'))}),
            **tracking_urls(ad))

    def __init__(self, config_file=None):
        self.config_file = config_file
        self.config = None
        if self.config_file:
            self.load_config(self.config_file)

    def load_config(self, config_file='aw_ad_upload.xlsx'):
        df = pd.read_excel(os.path.join(config_path, config_file))
        df = df.dropna(subset=[self.name])
        df = df.fillna('')
        df = self.check_urls(df)
        self.config = df.to_dict(orient='index')
        for k in self.config:
            for item in [self.final_url]:
                self.config[k][item] = self.config[k][item].split('|')

    def set_ad(self, ad_id):
        ad = Ad(self.config[ad_id])
        return ad

    def check_urls(self, df):
        """Add a scheme to a URL typed without one; a blank cell stays
        blank rather than becoming a bare ``http://``."""
        url_cols = [self.final_url, self.track_url]
        df = utl.data_to_type(df, str_col=url_cols)
        for col in url_cols:
            bare = (df[col] != '') & (df[col].str[:4] != 'http')
            df[col] = np.where(bare, 'http://' + df[col], df[col])
        return df

    def upload_all_creatives(self, api):
        creatives = set(self.config[x][self.marketing_image] for x in
                        self.config if self.config[x][self.marketing_image])
        img_cre = set(self.config[x][self.image] for x in
                      self.config if self.config[x][self.image])
        creatives = creatives.union(img_cre)
        cu = CreativeUpload()
        cu.upload_all(api, list(creatives))
        self.creative_filename_to_id(cu)
        return cu

    def creative_filename_to_id(self, cu):
        for k in self.config:
            for img in [self.marketing_image, self.image]:
                if self.config[k][img]:
                    self.config[k][img] = cu.get_id(
                        self.config[k][img], CreativeUpload.media_id)

    def upload_all_ads(self, api):
        cu = self.upload_all_creatives(api)
        total_ad = str(len(self.config))
        results = []
        for idx, ad_id in enumerate(self.config):
            logging.info('Uploading ad {} of {}.  '
                         'Ad Row: {}'.format(idx + 1, total_ad, ad_id + 2))
            result = self.upload_ad(api, ad_id, cu)
            result['pushed_values'] = utl.snapshot_values(
                self.config[ad_id], self.snapshot_cols)
            results.append(result)
        logging.info('{} ads uploaded.'.format(total_ad))
        return results

    def upload_ad(self, api, ad_id, cu):
        """Create one ad, or skip one the account already has by its name
        or the id in its mirrored name."""
        result = {
            'source_name': self.config[ad_id].get(self.name),
            'object_level': 'Ad',
            'uploader_type': 'Adwords',
            'platform_id': None,
            'parent_platform_id': None,
            'status': None,
            'error_code': None,
            'error_message': None,
        }
        try:
            ad = self.set_ad(ad_id)
        except ValueError as exc:
            return utl.fail_result(result, exc)
        if not ad.set_parent(api):
            result['status'] = 'skipped_dep_missing'
            result['error_message'] = (
                f'Ad group {ad.ad_group_name!r} not found in account')
            return result
        try:
            existing = (api.named_ad_id(ad.parent, ad.name)
                        if takes_name(ad.AdType) else api.unnamed_ad_live_id(
                            ad.parent, ad.ad_group_name, ad.name))
        except (ValueError, requests.RequestException) as exc:
            return utl.fail_result(result, exc)
        if existing:
            result['platform_id'] = existing
            result['status'] = 'skipped_exists'
            return result
        if ad.AdType in ASSET_AD_TYPES:
            try:
                operations = api.asset_ad_operations(ad)
            except (ValueError, requests.RequestException) as exc:
                return utl.fail_result(result, exc)
            _populate_aw_result(result, api.create_ad(ad, operations),
                                'adGroupAdResult')
            return result
        if ad.check_exists(api, cu):
            result['status'] = 'skipped_exists'
            return result
        r = api.create_ad(ad)
        _populate_aw_result(result, r)
        return result


class Ad(object):
    def __init__(self, ad_dict, cu=None):
        self.cu = cu
        self.ad_group_name = None
        self.campaign_name = None
        self.name = None
        self.headlinePart1 = None
        self.headlinePart2 = None
        self.headlinePart3 = None
        self.description = None
        self.description2 = None
        self.businessName = None
        self.shortHeadline = None
        self.longHeadline = None
        self.finalUrls = None
        self.trackingUrlTemplate = None
        self.finalUrlSuffix = None
        self.urlData = None
        self.displayUrl = None
        self.AdType = None
        self.marketingImage = None
        self.image = None
        self.extra_headlines = None
        self.extra_descriptions = None
        self.parent = None
        self.operand = None
        for k in ad_dict:
            setattr(self, k, ad_dict[k])
        self.ad_dict = self.create_ad_dict()
        if self.parent:
            self.set_operand()

    def __eq__(self, other):
        return self.operand == other.operand

    def __ne__(self, other):
        return not self.__eq__(other)

    def set_media_id_from_ref(self):
        if self.image and self.cu and isinstance(self.image, dict):
            media_id = self.cu.media_id_for_reference(
                self.image.get('referenceId'))
            if media_id is not None:
                self.image['mediaId'] = media_id

    def create_ad_dict(self):
        self.set_media_id_from_ref()
        if self.marketingImage and not str(self.marketingImage).isdigit():
            self.marketingImage = self.marketingImage['mediaId']
        if self.image and not str(self.image).isdigit():
            self.image = self.image['mediaId']
        if not self.AdType:
            self.AdType = 'responsiveSearchAd'
        final_ad_dict = {'finalUrls': self.finalUrls}
        if takes_name(self.AdType):
            final_ad_dict['name'] = self.name
        if self.trackingUrlTemplate:
            final_ad_dict['trackingUrlTemplate'] = str(
                self.trackingUrlTemplate)
        suffix = str(self.finalUrlSuffix or '').strip()
        if suffix and suffix != 'nan':
            final_ad_dict['finalUrlSuffix'] = suffix
        ad_dict = {}
        if self.AdType == 'responsiveSearchAd':
            headlines = [self.headlinePart1, self.headlinePart2,
                         self.headlinePart3, self.shortHeadline,
                         self.longHeadline, *pipe_list(self.extra_headlines)]
            headlines = [{'text': '{}'.format(x)} for x in headlines if x]
            ad_dict['headlines'] = headlines
            descriptions = [self.description, self.description2,
                            *pipe_list(self.extra_descriptions)]
            descriptions = [{'text': '{}'.format(x)} for x in descriptions if x]
            ad_dict['descriptions'] = descriptions
            self.set_pins_and_paths(ad_dict)
        if self.AdType == 'ExpandedTextAd':
            ad_dict['headlinePart1'] = '{}'.format(self.headlinePart1)
            ad_dict['headlinePart2'] = '{}'.format(self.headlinePart2)
            ad_dict['description'] = '{}'.format(self.description)
            if self.headlinePart3:
                ad_dict['headlinePart3'] = '{}'.format(self.headlinePart3)
            if self.description2:
                ad_dict['description2'] = '{}'.format(self.description2)
        if self.AdType == 'ResponsiveDisplayAd':
            ad_dict['businessName'] = '{}'.format(self.businessName)
            ad_dict['shortHeadline'] = '{}'.format(self.shortHeadline)
            ad_dict['longHeadline'] = '{}'.format(self.longHeadline)
            ad_dict['description'] = '{}'.format(self.description)
            ad_dict['marketingImage'] = {'mediaId': self.marketingImage}
        if self.AdType == 'ImageAd':
            ad_dict['image'] = {'mediaId': self.image}
            ad_dict['name'] = '{}'.format(self.name)
            ad_dict['displayUrl'] = '{}'.format(self.displayUrl)
        if ad_dict:
            key = AD_TYPE_KEYS.get(self.AdType, self.AdType)
            final_ad_dict[key] = ad_dict
        return final_ad_dict

    def set_pins_and_paths(self, ad_dict):
        """Put the Pins cell and the breadcrumbs on a responsive search ad.

        :raises ValueError: a pin on a line the ad lacks, or a second
            breadcrumb with no first.
        """
        for (lines, index), field in pin_tokens(
                getattr(self, AdUpload.pins, None)).items():
            if index >= len(ad_dict[lines]):
                raise ValueError(
                    f'Pins names {lines[:-1]} {index + 1}, and the ad has '
                    f'{len(ad_dict[lines])}. Pin a line the ad has.')
            ad_dict[lines][index]['pinnedField'] = field
        paths = {path: cell_text(getattr(self, column, None))
                 for column, path in RSA_PATHS.items()}
        if paths['path2'] and not paths['path1']:
            raise ValueError('Breadcrumb 2 shows only after Breadcrumb 1. '
                             'Fill Breadcrumb 1, or clear Breadcrumb 2.')
        ad_dict.update({path: text for path, text in paths.items() if text})

    def check_exists(self, api, cu):
        self.set_operand(api)
        if self in [Ad(api.ad_dict[x], cu) for x in api.ad_dict]:
            logging.warning('Ad already in account and not uploaded.  '
                            'Operator as follows: \n {}.'.format(self.operand))
            return True

    def set_parent(self, api):
        """Point the ad at its ad group; False when the group is not in
        the account, so the row is skipped rather than ending the run."""
        if not api.ad_dict:
            api.set_id_dict('all')
        parent = api.get_id(api.ag_dict, self.ad_group_name)
        if len(parent) == 0:
            logging.warning('Ad Group {} not in account.  Could not upload '
                            'ad'.format(self.ad_group_name))
            self.parent = None
            return False
        cid = api.client_customer_id.replace('-', '')
        self.parent = 'customers/{}/adGroups/{}'.format(cid, parent[0])
        return True

    def set_operand(self, api=None):
        if api:
            self.set_parent(api)
        self.operand = {
            'adGroup': self.parent,
            'ad': self.ad_dict,
        }


_IMAGE_FIELDS = {
    'marketingImages': AdUpload.marketing_images,
    'squareMarketingImages': AdUpload.square_images,
    'portraitMarketingImages': AdUpload.portrait_images,
    'tallPortraitMarketingImages': AdUpload.tall_portrait_images}
VIDEO_AD_COLS = (
    AdUpload.videos, AdUpload.long_headlines, AdUpload.call_to_action,
    AdUpload.breadcrumb1, AdUpload.breadcrumb2, AdUpload.logo_images,
    AdUpload.companion_banner)
ASSET_AD_COLS = (*VIDEO_AD_COLS, *_IMAGE_FIELDS.values())

UPDATE_COLUMN_FIELDS = {
    'Campaign': {
        CampaignUpload.name: 'name', CampaignUpload.sd: 'startDateTime',
        CampaignUpload.ed: 'endDateTime', CampaignUpload.budget: None,
        CampaignUpload.method: None, CampaignUpload.location: None,
        CampaignUpload.language: None, CampaignUpload.device_bids: None},
    'Adset': {AdGroupUpload.name: 'name', AdGroupUpload.bid_val: None,
              AdGroupUpload.audience_mode: 'targetingSetting',
              AdGroupUpload.audiences: None,
              **dict.fromkeys(DEMOGRAPHICS),
              AdGroupUpload.locations: None, AdGroupUpload.languages: None,
              AdGroupUpload.channels: 'demandGenAdGroupSettings'},
    'Ad': {AdUpload.final_url: 'finalUrls',
           AdUpload.track_url: 'trackingUrlTemplate',
           AdUpload.final_url_suffix: 'finalUrlSuffix',
           AdUpload.display_url: 'displayUrl',
           **{col: 'responsiveSearchAd' for col in (
               AdUpload.headline1, AdUpload.headline2, AdUpload.headline3,
               AdUpload.description, AdUpload.description2,
               AdUpload.extra_headlines, AdUpload.extra_descriptions,
               AdUpload.pins)},
           **{col: AD_TYPE_KEYS[VIDEO_AD] for col in (
               AdUpload.business_name, *VIDEO_AD_COLS)},
           **dict.fromkeys(_IMAGE_FIELDS.values(),
                           AD_TYPE_KEYS[DEMAND_GEN_IMAGE_AD])},
}

CRITERIA_COLUMNS = (*CRITERIA_KINDS, CampaignUpload.device_bids)
ADGROUP_PLACE_COLUMNS = {AdGroupUpload.locations: 'location',
                         AdGroupUpload.languages: 'language'}
ADGROUP_CRITERIA_COLUMNS = (AdGroupUpload.audiences, *DEMOGRAPHICS,
                            *ADGROUP_PLACE_COLUMNS)

RSA_TEXT_COLS = tuple(col for col, field in UPDATE_COLUMN_FIELDS['Ad'].items()
                      if field == 'responsiveSearchAd')
RSA_PATHS = {AdUpload.breadcrumb1: 'path1', AdUpload.breadcrumb2: 'path2'}
ONE_TEXT_COLS = (AdUpload.headline1, AdUpload.headline2, AdUpload.headline3,
                 AdUpload.description, AdUpload.description2,
                 AdUpload.business_name, AdUpload.breadcrumb1,
                 AdUpload.breadcrumb2)
_TEXTS, _TEXT, _PLAIN, _VIDEOS, _IMAGES, _CALLS = (
    'texts', 'text', 'plain', 'videos', 'images', 'calls')
_HEADLINES = (_TEXTS, (AdUpload.headline1, AdUpload.headline2,
                       AdUpload.headline3, AdUpload.extra_headlines))
_DESCRIPTIONS = (_TEXTS, (AdUpload.description, AdUpload.description2,
                          AdUpload.extra_descriptions))
_LONG_HEADLINES = (_TEXTS, (AdUpload.long_headlines,))
_VIDEO = (_VIDEOS, (AdUpload.videos,))
_LOGOS = (_IMAGES, (AdUpload.logo_images,))
_BUSINESS = (_TEXT, (AdUpload.business_name,))
_CRUMBS = {'breadcrumb1': (_PLAIN, (AdUpload.breadcrumb1,)),
           'breadcrumb2': (_PLAIN, (AdUpload.breadcrumb2,))}
ASSET_AD_FIELDS = {
    AD_TYPE_KEYS[VIDEO_AD]: {
        'headlines': _HEADLINES, 'longHeadlines': _LONG_HEADLINES,
        'descriptions': _DESCRIPTIONS,
        'callToActions': (_TEXTS, (AdUpload.call_to_action,)),
        'businessName': _BUSINESS, **_CRUMBS, 'videos': _VIDEO,
        'logoImages': _LOGOS,
        'companionBanners': (_IMAGES, (AdUpload.companion_banner,))},
    AD_TYPE_KEYS[DEMAND_GEN_VIDEO_AD]: {
        'headlines': _HEADLINES, 'longHeadlines': _LONG_HEADLINES,
        'descriptions': _DESCRIPTIONS, 'videos': _VIDEO, 'logoImages': _LOGOS,
        **_CRUMBS, 'businessName': _BUSINESS,
        'callToActions': (_CALLS, (AdUpload.call_to_action,))},
    AD_TYPE_KEYS[DEMAND_GEN_IMAGE_AD]: {
        **{field: (_IMAGES, (col,)) for field, col in _IMAGE_FIELDS.items()},
        'logoImages': _LOGOS,
        'headlines': _HEADLINES,
        'descriptions': _DESCRIPTIONS,
        'businessName': (_PLAIN, (AdUpload.business_name,)),
        'callToActionText': (_PLAIN, (AdUpload.call_to_action,))}}
AD_BODY_COLS = tuple(
    col for col, field in UPDATE_COLUMN_FIELDS['Ad'].items()
    if field == 'responsiveSearchAd' or field in ASSET_AD_FIELDS)
ASSET_AD_REQUIRED = {
    AD_TYPE_KEYS[VIDEO_AD]: (
        ('headlines', 'longHeadlines', 'descriptions', 'videos'),
        'A video responsive ad needs a headline, a long headline, a '
        'description and a video.'),
    AD_TYPE_KEYS[DEMAND_GEN_VIDEO_AD]: (
        ('businessName', 'headlines', 'descriptions', 'videos'),
        'A Demand Gen video ad needs a business name, a headline, a '
        'description and a YouTube video.'),
    AD_TYPE_KEYS[DEMAND_GEN_IMAGE_AD]: (
        ('businessName', 'headlines', 'descriptions', 'logoImages',
         tuple(_IMAGE_FIELDS)),
        'A Demand Gen image ad needs a business name, a headline, a '
        'description, a logo and at least one image.'),
}
DEMAND_GEN_TEXT_LIMITS = {
    AD_TYPE_KEYS[DEMAND_GEN_VIDEO_AD]: {
        'headlines': 40, 'longHeadlines': 90, 'descriptions': 90,
        'businessName': 25},
    AD_TYPE_KEYS[DEMAND_GEN_IMAGE_AD]: {
        'headlines': 30, 'descriptions': 90, 'businessName': 25},
}
DEMAND_GEN_MOST = 5
YOUTUBE_ID = re.compile(r'[\w-]+')


def asset_text_problems(key, row):
    """What in a Demand Gen ad's copy Google would refuse, each a short
    phrase such as ``6 descriptions``."""
    problems = []
    for field, limit in DEMAND_GEN_TEXT_LIMITS.get(key, {}).items():
        texts = _cell_texts(row, ASSET_AD_FIELDS[key][field][1])
        label = _snake(field).replace('_', ' ')
        long_ones = sum(len(text) > limit for text in texts)
        if long_ones:
            problems.append(
                f'{long_ones} of the {label} over {limit} characters')
        if len(texts) > DEMAND_GEN_MOST and field != 'businessName':
            problems.append(f'{len(texts)} {label}')
    return problems


def missing_asset_parts(key, row, columns=None):
    """What an asset-built ad of type ``key`` lacks, or ``''``; with
    ``columns`` only the parts those edited cells feed."""
    fields = ASSET_AD_FIELDS[key]
    groups, message = ASSET_AD_REQUIRED[key]
    for group in groups:
        cells = [cell for field in ((group,) if isinstance(group, str)
                                    else group)
                 for cell in fields[field][1]]
        if columns is not None and not set(cells) & set(columns):
            continue
        if not _cell_texts(row, cells):
            return message
    return ''


def _cell_texts(row, cells):
    """The non-blank texts of ``cells`` in order, one per ``|`` part."""
    texts = []
    for cell in cells:
        value = row.get(cell)
        texts += ([cell_text(value)] if cell in ONE_TEXT_COLS
                  else pipe_list(value))
    return [text for text in texts if text]


def video_places(key, texts):
    """``(YouTube ids, adVideoAssetInfos)`` for a Videos cell's parts; only
    a Demand Gen video ad takes a placement."""
    tokens = [video_token(text) for text in texts]
    if key != AD_TYPE_KEYS[DEMAND_GEN_VIDEO_AD] and any(
            info for _video_id, info in tokens):
        raise ValueError(
            'Only a Demand Gen video ad takes a placement after a video '
            f'id. Remove everything from {AUDIENCE_SEP} on in Videos.')
    return ([video_id for video_id, _info in tokens],
            [info for _video_id, info in tokens])


def _asset_values(kind, texts):
    """``(asset type, values)`` for a Videos or Demand Gen Call to Action
    cell's parts, refusing one Google cannot hold."""
    if kind == _VIDEOS:
        if not all(YOUTUBE_ID.fullmatch(text) for text in texts):
            raise ValueError(
                'Videos takes YouTube video ids with | between them, such '
                'as dQw4w9WgXcQ, not links.')
        return YOUTUBE_VIDEO, texts
    actions = [_enum_word(text) for text in texts]
    wrong = [action for action in actions
             if not CALL_TO_ACTION_VALUE.fullmatch(action)]
    if wrong:
        raise ValueError(
            f'Call to Action "{wrong[0]}" is not a button Google Ads '
            'offers a Demand Gen video ad. Use its action, such as '
            'LEARN_MORE or SHOP_NOW.')
    return CALL_TO_ACTION, actions


def _image_asset(customer, image_id):
    """An image asset's resource name from a media cell's id, which a
    blank-holding column reads as a float."""
    if image_id.endswith('.0'):
        image_id = image_id[:-2]
    if not image_id.isdigit():
        raise ValueError(
            f'"{image_id}" is not an image in this Google Ads account. '
            'Upload the image in Google Ads, then paste the asset id it '
            'shows, such as 123456789.')
    return f'customers/{customer}/assets/{image_id}'


UPDATE_SERVICES = {
    'Campaign': ('campaigns', 'campaignOperation'),
    'Adset': ('adGroups', 'adGroupOperation'),
    'Ad': ('ads', 'adOperation'),
}

CLEARABLE_UPDATE_COLS = frozenset((
    AdUpload.track_url, AdUpload.display_url, AdUpload.final_url_suffix,
    AdUpload.extra_headlines, AdUpload.extra_descriptions,
    AdUpload.call_to_action, AdUpload.breadcrumb1, AdUpload.breadcrumb2,
    AdUpload.companion_banner, AdUpload.pins,
    *ADGROUP_CRITERIA_COLUMNS, AdGroupUpload.audience_mode,
    AdGroupUpload.channels))


class CreativeUpload(utl.BaseCreativeStore):
    """Google Ads creative store. Persists filename -> image-asset id
    in ``aw_creative_ids.csv`` and resolves it for ad creation. The
    per-file upload (``assets:mutate``) lives on ``AwApi`` so this
    class is the shared find-new / persist bookkeeping only.
    """
    file_name = 'file_name'
    media_id = 'mediaId'
    reference_id = 'referenceId'
    fn_col = file_name
    id_cols = (media_id, reference_id)

    def __init__(self, id_file_name='aw_creative_ids.csv',
                 creative_path='creative/'):
        super().__init__(id_file_name, creative_path)

    def _upload_one(self, api, file_path):
        return api.upload_creative(file_path)

    def media_id_for_reference(self, reference_id):
        """Reverse-resolve an asset's mediaId from its referenceId."""
        for rec in self.records.values():
            if rec.get(self.reference_id) == reference_id:
                return rec.get(self.media_id)
        return None


LIVE_UPLOADS = {'Campaign': CampaignUpload, 'Adset': AdGroupUpload,
                'Ad': AdUpload}
