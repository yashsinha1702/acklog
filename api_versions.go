package main

// ApiVersions is the first thing a Kafka client sends on a new connection.
// It asks: "which operations do you support, and which versions of each?"
// The client then picks, for every operation, the newest version both sides
// understand. This is how old clients talk to new brokers and the other way
// round.

const apiKeyApiVersions = 18

// supportedAPI says that we handle one operation, from minVersion to
// maxVersion inclusive.
type supportedAPI struct {
	apiKey     int16
	minVersion int16
	maxVersion int16
}

// apiVersionsRange is the range of ApiVersions versions we understand.
// Versions 0 to 2 use the old format; 3 and 4 use the flexible format.
var apiVersionsRange = supportedAPI{apiKey: apiKeyApiVersions, minVersion: 0, maxVersion: 4}

// supportedAPIs is what we tell clients we can do. It grows as the broker
// learns new operations.
var supportedAPIs = []supportedAPI{
	// Produce version 3 is the first that carries messages in today's batch
	// format. Version 8 changes the response, so we stop at 7.
	{apiKey: apiKeyProduce, minVersion: 3, maxVersion: 7},
	// Fetch version 4 is the oldest that Kafka itself still accepts. Version
	// 7 adds "fetch sessions", which we do not have.
	{apiKey: apiKeyFetch, minVersion: 4, maxVersion: 6},
	// ListOffsets versions 2 and 3 have the same format.
	{apiKey: apiKeyListOffsets, minVersion: 2, maxVersion: 3},
	// Metadata versions 4 to 6 share one request format, and their responses
	// differ in a single field.
	{apiKey: apiKeyMetadata, minVersion: 4, maxVersion: 6},
	// The seven requests of consumer groups. For each we speak the versions
	// that share one format: later versions add things we do not have, like
	// members that keep their place across restarts.
	{apiKey: apiKeyOffsetCommit, minVersion: 3, maxVersion: 4},
	{apiKey: apiKeyOffsetFetch, minVersion: 3, maxVersion: 4},
	{apiKey: apiKeyFindCoordinator, minVersion: 1, maxVersion: 2},
	{apiKey: apiKeyJoinGroup, minVersion: 2, maxVersion: 4},
	{apiKey: apiKeyHeartbeat, minVersion: 1, maxVersion: 2},
	{apiKey: apiKeyLeaveGroup, minVersion: 1, maxVersion: 2},
	{apiKey: apiKeySyncGroup, minVersion: 1, maxVersion: 2},
	apiVersionsRange,
	// CreateTopics versions 2 to 4 all have the same format.
	{apiKey: apiKeyCreateTopics, minVersion: 2, maxVersion: 4},
	// InitProducerId versions 0 and 1 have the same format. Version 2 is the
	// first in the flexible format.
	{apiKey: apiKeyInitProducerId, minVersion: 0, maxVersion: 1},
}

// isSupported reports whether we handle this version of this operation.
func isSupported(apiKey, version int16) bool {
	for _, api := range supportedAPIs {
		if api.apiKey == apiKey {
			return version >= api.minVersion && version <= api.maxVersion
		}
	}
	return false
}

// handleApiVersions reads the rest of an ApiVersions request (the header has
// already been read) and returns the response.
func handleApiVersions(header requestHeader, r *reader) ([]byte, error) {
	version := header.apiVersion

	if version < apiVersionsRange.minVersion || version > apiVersionsRange.maxVersion {
		// The client used a version we do not know, so we cannot read the rest
		// of its request. Kafka's rule for this one case: answer in the oldest
		// format (version 0), set the error code, and list only the
		// ApiVersions range we do support. The client then asks again with a
		// version from that range.
		onlyApiVersions := []supportedAPI{apiVersionsRange}
		return encodeApiVersionsResponse(header.correlationID, 0, errorUnsupportedVersion, onlyApiVersions), nil
	}

	if version >= 3 {
		// Flexible versions carry a few more fields. We do not use them yet,
		// but reading them checks that the request is well formed.
		r.skipTaggedFields() // the end of the request header
		r.compactString()    // the client library's name, e.g. "apache-kafka-java"
		r.compactString()    // the client library's version
		r.skipTaggedFields() // the end of the request
		if r.err != nil {
			return nil, r.err
		}
	}

	return encodeApiVersionsResponse(header.correlationID, version, 0, supportedAPIs), nil
}

// encodeApiVersionsResponse builds the bytes of an ApiVersions response in the
// format of the given version.
func encodeApiVersionsResponse(correlationID int32, version int16, errorCode int16, apis []supportedAPI) []byte {
	flexible := version >= 3
	var w writer

	// Response header: only the correlation ID. Other flexible responses also
	// carry tagged fields here, but ApiVersions never does, so that a client
	// can read the answer before it knows which versions the broker speaks.
	w.int32(correlationID)

	w.int16(errorCode)

	// The list of APIs. Old format: a 4-byte count. Flexible format: a varint
	// holding the count plus one.
	if flexible {
		w.uvarint(uint64(len(apis)) + 1)
	} else {
		w.int32(int32(len(apis)))
	}
	for _, api := range apis {
		w.int16(api.apiKey)
		w.int16(api.minVersion)
		w.int16(api.maxVersion)
		if flexible {
			w.noTaggedFields()
		}
	}

	// Throttle time (added in version 1): how long the broker delayed this
	// client for sending too much. We never throttle, so it is always zero.
	if version >= 1 {
		w.int32(0)
	}
	if flexible {
		w.noTaggedFields()
	}

	return w.buf
}
