"""Convert the official binary GTFS Service Alerts feed to the JSON structure the loader already reads.

The provider reserves the JSON feed for testing, so production collects Protocol Buffers. Only the standard
library is used. The output mirrors the provider's JSON (camelCase keys, enum names, 64-bit integers as
strings, only fields present on the wire), so alert version hashes continue across the change of format.
Any field or enum value this module does not know raises: source content is never silently dropped.
"""

# message -> {field number: (JSON name, type, repeated)}
CAUSE = {1: 'UNKNOWN_CAUSE', 2: 'OTHER_CAUSE', 3: 'TECHNICAL_PROBLEM', 4: 'STRIKE', 5: 'DEMONSTRATION',
         6: 'ACCIDENT', 7: 'HOLIDAY', 8: 'WEATHER', 9: 'MAINTENANCE', 10: 'CONSTRUCTION',
         11: 'POLICE_ACTIVITY', 12: 'MEDICAL_EMERGENCY'}
EFFECT = {1: 'NO_SERVICE', 2: 'REDUCED_SERVICE', 3: 'SIGNIFICANT_DELAYS', 4: 'DETOUR', 5: 'ADDITIONAL_SERVICE',
          6: 'MODIFIED_SERVICE', 7: 'OTHER_EFFECT', 8: 'UNKNOWN_EFFECT', 9: 'STOP_MOVED', 10: 'NO_EFFECT',
          11: 'ACCESSIBILITY_ISSUE'}
SEVERITY = {1: 'UNKNOWN_SEVERITY', 2: 'INFO', 3: 'WARNING', 4: 'SEVERE'}
INCREMENTALITY = {0: 'FULL_DATASET', 1: 'DIFFERENTIAL'}
RELATIONSHIP = {0: 'SCHEDULED', 1: 'ADDED', 2: 'UNSCHEDULED', 3: 'CANCELED', 5: 'REPLACEMENT',
                6: 'DUPLICATED', 7: 'DELETED', 8: 'NEW'}

SCHEMA = {
    'FeedMessage': {1: ('header', 'FeedHeader', False), 2: ('entity', 'FeedEntity', True)},
    'FeedHeader': {1: ('gtfsRealtimeVersion', 'string', False), 2: ('incrementality', INCREMENTALITY, False),
                   3: ('timestamp', 'uint64', False), 4: ('feedVersion', 'string', False)},
    'FeedEntity': {1: ('id', 'string', False), 2: ('isDeleted', 'bool', False), 5: ('alert', 'Alert', False)},
    'Alert': {1: ('activePeriod', 'TimeRange', True), 5: ('informedEntity', 'EntitySelector', True),
              6: ('cause', CAUSE, False), 7: ('effect', EFFECT, False), 8: ('url', 'TranslatedString', False),
              10: ('headerText', 'TranslatedString', False), 11: ('descriptionText', 'TranslatedString', False),
              12: ('ttsHeaderText', 'TranslatedString', False), 13: ('ttsDescriptionText', 'TranslatedString', False),
              14: ('severityLevel', SEVERITY, False)},
    'TimeRange': {1: ('start', 'uint64', False), 2: ('end', 'uint64', False)},
    'EntitySelector': {1: ('agencyId', 'string', False), 2: ('routeId', 'string', False),
                       3: ('routeType', 'int32', False), 4: ('trip', 'TripDescriptor', False),
                       5: ('stopId', 'string', False), 6: ('directionId', 'int32', False)},
    # Field 7 carries the Swiss originalTripId (the SJYID used for matching); standard bindings misread it.
    'TripDescriptor': {1: ('tripId', 'string', False), 2: ('startTime', 'string', False),
                       3: ('startDate', 'string', False), 4: ('scheduleRelationship', RELATIONSHIP, False),
                       5: ('routeId', 'string', False), 6: ('directionId', 'int32', False),
                       7: ('originalTripId', 'string', False)},
    'TranslatedString': {1: ('translation', 'Translation', True)},
    'Translation': {1: ('text', 'string', False), 2: ('language', 'string', False)},
}


def _varint(data, position):
    value = shift = 0
    while True:
        if position >= len(data) or shift > 63:
            raise ValueError('Truncated or oversized varint')
        byte = data[position]
        position += 1
        value |= (byte & 0x7F) << shift
        if not byte & 0x80:
            return value, position
        shift += 7


def _decode(data, message):
    schema, result, position = SCHEMA[message], {}, 0
    while position < len(data):
        key, position = _varint(data, position)
        number, wire = key >> 3, key & 7
        if number not in schema:
            raise ValueError(f'Unknown field {number} in {message}')
        name, kind, repeated = schema[number]
        expected = 2 if isinstance(kind, str) and (kind in SCHEMA or kind == 'string') else 0
        if wire != expected:
            raise ValueError(f'Unexpected wire type {wire} for {message}.{name}')
        value, position = _varint(data, position)
        if wire == 2:
            end = position + value
            if end > len(data):
                raise ValueError(f'Truncated {message}.{name}')
            chunk, position = data[position:end], end
            value = chunk.decode('utf-8') if kind == 'string' else _decode(chunk, kind)
        elif isinstance(kind, dict):
            if value not in kind:
                raise ValueError(f'Unknown enum value {value} for {message}.{name}')
            value = kind[value]
        elif kind == 'uint64':
            value = str(value)
        elif kind == 'int32':
            value = value - (1 << 64) if value >= 1 << 63 else value
        elif kind == 'bool':
            value = bool(value)
        if repeated:
            result.setdefault(name, []).append(value)
        elif name in result:
            raise ValueError(f'Repeated singular field {message}.{name}')
        else:
            result[name] = value
    return result


def to_json_feed(payload: bytes) -> dict:
    """Decode one complete feed. Raises ValueError for anything incomplete or unrecognised."""
    feed = _decode(memoryview(bytes(payload)).tobytes(), 'FeedMessage')
    if 'header' not in feed or 'gtfsRealtimeVersion' not in feed['header']:
        raise ValueError('Invalid GTFS-SA feed header')
    return feed
