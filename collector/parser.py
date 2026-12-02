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
    record = view.get('record') or {}
    author = view.get('author') or {}
    uri = view.get('uri')
    match = URI.fullmatch(uri or '')
    flags = []
    if not match:
        flags.append('invalid_uri')
    if not DID.fullmatch(author.get('did') or ''):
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
    for facet in record.get('facets') or []:
        for feature in facet.get('features') or []:
            kind = feature.get('$type', '')
            if kind.endswith('#tag') and feature.get('tag'):
                tags.append({'source': 'facet', 'tag': feature['tag']})
            if kind.endswith('#link') and feature.get('uri'):
                urls.append(feature['uri'])
            if kind.endswith('#mention') and feature.get('did'):
                mentions.append(feature['did'])
    tags += [{'source': 'record', 'tag': x} for x in record.get('tags') or []]
    tags += [{'source': 'text', 'tag': x} for x in re.findall(r'(?<!\w)#([^\s#]+)', text or '')]
    embed = record.get('embed') or {}
    embed_type = embed.get('$type')
    quote = embed.get('record') or {}
    if embed_type == 'app.bsky.embed.recordWithMedia':
        quote = quote.get('record') or {}
    quote_uri = quote.get('uri')
    external = (embed.get('external') or (embed.get('media') or {}).get('external') or {}).get('uri')
    if external:
        urls.append(external)
    reply = record.get('reply') or {}
    parent = (reply.get('parent') or {}).get('uri')
    root = (reply.get('root') or {}).get('uri')
    media=embed.get('media') or embed
    alt_texts=[image.get('alt','') for image in media.get('images',[]) if isinstance(image,dict)]
    if media.get('alt') is not None:
        alt_texts.append(media['alt'])
    result = dict(post_uri=uri, post_cid=view.get('cid'),
                  post_url=('https://bsky.app/profile/%s/post/%s' % match.groups()) if match else None,
                  text=text, created_at_raw=created,
                  created_at_utc=precise_iso(stamp,created) if stamp else None,
                  created_at_local=precise_iso(stamp.astimezone(ZoneInfo(timezone_name)),created) if stamp else None,
                  minute_bucket_utc=stamp.replace(second=0, microsecond=0).isoformat().replace('+00:00', 'Z') if stamp else None,
                  indexed_at=view.get('indexedAt'), time_quality=','.join(flags) or 'ok',
                  author_did=author.get('did'), author_handle=author.get('handle'),
                  author_display_name=author.get('displayName'), author_created_at=author.get('createdAt'),
                  author_labels_json=json_value(author.get('labels') or []), langs_json=json_value(record.get('langs') or []),
                  hashtags_json=json_value(tags), urls_json=json_value(list(dict.fromkeys(urls))),
                  mentions_json=json_value(list(dict.fromkeys(mentions))),
                  alt_texts_json=json_value(alt_texts),topic_review_status='unreviewed',
                  reply_parent_cid=(reply.get('parent') or {}).get('cid'),reply_root_cid=(reply.get('root') or {}).get('cid'),
                  is_reply=bool(reply), reply_parent_uri=parent, reply_root_uri=root, reply_parent_did=uri_did(parent),
                  is_quote=bool(quote_uri), quote_uri=quote_uri, quote_author_did=uri_did(quote_uri),
                  has_media=bool(embed_type and ('images' in embed_type or 'video' in embed_type or 'recordWithMedia' in embed_type)),
                  embed_type=embed_type, valid=int(not flags), text_valid=int(not flags and bool(text and text.strip())))
    try:
        result['indexed_delta_seconds'] = (parse_time(view.get('indexedAt'))-stamp).total_seconds() if stamp else None
    except (ValueError, TypeError):
        result['indexed_delta_seconds'] = None
    for source, target in [('likeCount', 'like_count'), ('replyCount', 'reply_count'), ('repostCount', 'repost_count'), ('quoteCount', 'quote_count')]:
        result[target] = view.get(source)
    return result
