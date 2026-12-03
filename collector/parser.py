"""Normalize public PostViews; original declared time remains authoritative."""
import json
import re
from datetime import datetime, timezone
from zoneinfo import ZoneInfo

URI = re.compile(r'^at://(did:[a-z0-9]+:[A-Za-z0-9._:%-]+)/app\.bsky\.feed\.post/([A-Za-z0-9._~:-]+)$')
DID = re.compile(r'^did:[a-z0-9]+:[A-Za-z0-9._:%-]+$')


def parse_time(value):
    if not isinstance(value, str):
        raise ValueError('missing time')
    normalized = re.sub(r'[.,](\d+)', lambda match: '.' + match.group(1)[:6].ljust(6, '0'), value.replace('Z', '+00:00'), count=1)
    result = datetime.fromisoformat(normalized)
    if result.tzinfo is None:
        raise ValueError('timezone required')
    return result.astimezone(timezone.utc)


def precise_iso(stamp, original):
    # datetime supports microseconds; preserve the original fractional digits too.
    fraction = re.search(r'[T ]\d{2}:\d{2}:\d{2}([.,]\d+)', original or '')
    base = stamp.replace(microsecond=0).isoformat()
    if fraction:
        base = base[:19] + '.' + fraction.group(1)[1:] + base[19:]
    return base.replace('+00:00', 'Z')


def json_value(value):
    return json.dumps(value, ensure_ascii=False, separators=(',', ':'))


def uri_did(value):
    match = URI.fullmatch(value or '')
    return match.group(1) if match else None


def normalize_post(view, study_start, study_end, timezone_name='America/New_York'):
    view = view if isinstance(view, dict) else {}
    record = view.get('record') if isinstance(view.get('record'), dict) else {}
    author = view.get('author') if isinstance(view.get('author'), dict) else {}
    uri = view.get('uri') if isinstance(view.get('uri'), str) else None
    match = URI.fullmatch(uri or '')
    flags = []
    if not match:
        flags.append('invalid_uri')
    author_did = author.get('did') if isinstance(author.get('did'), str) else None
    if not DID.fullmatch(author_did or ''):
        flags.append('invalid_author')
    text = record.get('text')
    if not isinstance(text, str):
        text = None
        flags.append('unreadable_record')
    created = record.get('createdAt')
    stamp = None
    try:
        stamp = parse_time(created)
        if not parse_time(study_start) <= stamp < parse_time(study_end):
            flags.append('outside_study')
    except (ValueError, TypeError):
        flags.append('missing_time' if created is None else 'invalid_time')
    tags, urls, mentions = [], [], []
    facets = record.get('facets') if isinstance(record.get('facets'), list) else []
    for facet in facets:
        if not isinstance(facet, dict):
            continue
        features = facet.get('features') if isinstance(facet.get('features'), list) else []
        for feature in features:
            if not isinstance(feature, dict):
                continue
            kind = feature.get('$type') if isinstance(feature.get('$type'), str) else ''
            if kind.endswith('#tag') and isinstance(feature.get('tag'), str) and feature.get('tag'):
                tags.append({'source': 'facet', 'tag': feature['tag']})
            if kind.endswith('#link') and isinstance(feature.get('uri'), str) and feature.get('uri'):
                urls.append(feature['uri'])
            if kind.endswith('#mention') and isinstance(feature.get('did'), str) and feature.get('did'):
                mentions.append(feature['did'])
    record_tags = record.get('tags') if isinstance(record.get('tags'), list) else []
    tags += [{'source': 'record', 'tag': x} for x in record_tags if isinstance(x, str)]
    tags += [{'source': 'text', 'tag': x} for x in re.findall(r'(?<!\w)#([^\s#]+)', text or '')]
    embed = record.get('embed') if isinstance(record.get('embed'), dict) else {}
    quality_warnings = []
    def optional_string(obj, key, field):
        value = obj.get(key)
        if value is not None and not isinstance(value, str):
            quality_warnings.append('invalid_' + field)
            return None
        return value

    created_raw = optional_string(record, 'createdAt', 'created_at_raw')
    indexed_at = optional_string(view, 'indexedAt', 'indexed_at')
    post_cid = optional_string(view, 'cid', 'post_cid')
    author_handle = optional_string(author, 'handle', 'author_handle')
    author_display_name = optional_string(author, 'displayName', 'author_display_name')
    author_created_at = optional_string(author, 'createdAt', 'author_created_at')
    embed_type = optional_string(embed, '$type', 'embed_type')
    quote = embed.get('record') if isinstance(embed.get('record'), dict) else {}
    if embed_type == 'app.bsky.embed.recordWithMedia':
        quote = quote.get('record') if isinstance(quote.get('record'), dict) else {}
    quote_uri = quote.get('uri') if isinstance(quote.get('uri'), str) else None
    external_object = embed.get('external') if isinstance(embed.get('external'), dict) else {}
    media_object = embed.get('media') if isinstance(embed.get('media'), dict) else {}
    media_external = media_object.get('external') if isinstance(media_object.get('external'), dict) else {}
    external = (external_object or media_external).get('uri')
    if not isinstance(external, str):
        external = None
    if external:
        urls.append(external)
    reply = record.get('reply') if isinstance(record.get('reply'), dict) else {}
    parent_object = reply.get('parent') if isinstance(reply.get('parent'), dict) else {}
    root_object = reply.get('root') if isinstance(reply.get('root'), dict) else {}
    parent = parent_object.get('uri') if isinstance(parent_object.get('uri'), str) else None
    root = root_object.get('uri') if isinstance(root_object.get('uri'), str) else None
    media=media_object or embed
    images = media.get('images') if isinstance(media.get('images'), list) else []
    alt_texts=[image.get('alt','') for image in images if isinstance(image,dict)]
    if media.get('alt') is not None:
        alt_texts.append(media['alt'])
    result = dict(post_uri=uri, post_cid=post_cid,
                  post_url=('https://bsky.app/profile/%s/post/%s' % match.groups()) if match else None,
                  text=text, created_at_raw=created_raw,
                  created_at_utc=precise_iso(stamp,created) if stamp else None,
                  created_at_local=precise_iso(stamp.astimezone(ZoneInfo(timezone_name)),created) if stamp else None,
                  minute_bucket_utc=stamp.replace(second=0, microsecond=0).isoformat().replace('+00:00', 'Z') if stamp else None,
                  indexed_at=indexed_at, time_quality=','.join(flags) or 'ok',
                  author_did=author_did, author_handle=author_handle,
                  author_display_name=author_display_name, author_created_at=author_created_at,
                  author_labels_json=json_value(author.get('labels') or []),
                  langs_json=json_value([lang for lang in record.get('langs',[]) if isinstance(lang,str)] if isinstance(record.get('langs'),list) else []),
                  hashtags_json=json_value(tags), urls_json=json_value(list(dict.fromkeys(urls))),
                  mentions_json=json_value(list(dict.fromkeys(mentions))),
                  alt_texts_json=json_value(alt_texts),topic_review_status='unreviewed',
                  reply_parent_cid=optional_string(parent_object, 'cid', 'reply_parent_cid'),
                  reply_root_cid=optional_string(root_object, 'cid', 'reply_root_cid'),
                  is_reply=bool(reply), reply_parent_uri=parent, reply_root_uri=root, reply_parent_did=uri_did(parent),
                  is_quote=bool(quote_uri), quote_uri=quote_uri, quote_author_did=uri_did(quote_uri),
                  has_media=bool(isinstance(embed_type,str) and ('images' in embed_type or 'video' in embed_type or 'recordWithMedia' in embed_type)),
                  embed_type=embed_type, valid=int(not flags), text_valid=int(not flags and bool(text and text.strip())))
    try:
        result['indexed_delta_seconds'] = (parse_time(view.get('indexedAt'))-stamp).total_seconds() if stamp else None
    except (ValueError, TypeError):
        result['indexed_delta_seconds'] = None
    result['quality_warnings']=quality_warnings
    for source, target in [('likeCount', 'like_count'), ('replyCount', 'reply_count'), ('repostCount', 'repost_count'), ('quoteCount', 'quote_count')]:
        count=view.get(source)
        if count is not None and (type(count) is not int or count<0):
            result[target]=None
            result['quality_warnings'].append('invalid_'+target)
        else:
            result[target]=count
    return result
