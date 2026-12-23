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

	// flexibleFrom is the first version of the operation that uses the
	// flexible format (see wire.go). Kafka decided it, not we. For most
	// operations it lies above the versions we handle.
	flexibleFrom int16
}

// apiVersionsRange is the range of ApiVersions versions we understand.
// Versions 0 to 2 use the old format; 3 and 4 use the flexible format.
var apiVersionsRange = supportedAPI{apiKey: apiKeyApiVersions, minVersion: 0, maxVersion: 4, flexibleFrom: 3}

// supportedAPIs is what we tell clients we can do. It grows as the broker
// learns new operations.
var supportedAPIs = []supportedAPI{
	// Produce version 3 is the first that carries messages in today's batch
	// format. Version 8 changes the response, so we stop at 7.
	{apiKey: apiKeyProduce, minVersion: 3, maxVersion: 7, flexibleFrom: 9},
	// Fetch version 4 is the oldest that Kafka itself still accepts. Version
	// 7 adds "fetch sessions", which we do not have.
	{apiKey: apiKeyFetch, minVersion: 4, maxVersion: 6, flexibleFrom: 12},
	// ListOffsets versions 2 and 3 have the same format.
	{apiKey: apiKeyListOffsets, minVersion: 2, maxVersion: 3, flexibleFrom: 6},
	// Metadata version 4 is the oldest that Kafka itself still accepts, and
	// 13 is the newest there is. From version 10 on it carries topic IDs.
	{apiKey: apiKeyMetadata, minVersion: 4, maxVersion: 13, flexibleFrom: 9},
	// The seven requests of consumer groups. For each we speak the versions
	// that share one format: later versions add things we do not have, like
	// members that keep their place across restarts.
	{apiKey: apiKeyOffsetCommit, minVersion: 3, maxVersion: 4, flexibleFrom: 8},
	{apiKey: apiKeyOffsetFetch, minVersion: 3, maxVersion: 4, flexibleFrom: 6},
	{apiKey: apiKeyFindCoordinator, minVersion: 1, maxVersion: 2, flexibleFrom: 3},
	{apiKey: apiKeyJoinGroup, minVersion: 2, maxVersion: 4, flexibleFrom: 6},
	{apiKey: apiKeyHeartbeat, minVersion: 1, maxVersion: 2, flexibleFrom: 4},
	{apiKey: apiKeyLeaveGroup, minVersion: 1, maxVersion: 2, flexibleFrom: 4},
	{apiKey: apiKeySyncGroup, minVersion: 1, maxVersion: 2, flexibleFrom: 4},
	apiVersionsRange,
	// CreateTopics versions 2 to 4 all have the same format.
	{apiKey: apiKeyCreateTopics, minVersion: 2, maxVersion: 4, flexibleFrom: 5},
	// InitProducerId versions 0 and 1 have the same format.
	{apiKey: apiKeyInitProducerId, minVersion: 0, maxVersion: 1, flexibleFrom: 2},
	// ShareGroupHeartbeat has one version. It never had the old format.
	{apiKey: apiKeyShareGroupHeartbeat, minVersion: 1, maxVersion: 1, flexibleFrom: 0},
	// ShareFetch has a version 2 as well, which adds ways to ask for messages
	// that acklog does not have.
	{apiKey: apiKeyShareFetch, minVersion: 1, maxVersion: 1, flexibleFrom: 0},
	// So does ShareAcknowledge: its version 2 can ask for more time for a
	// message.
	{apiKey: apiKeyShareAcknowledge, minVersion: 1, maxVersion: 1, flexibleFrom: 0},
}

// findAPI returns what the list above says about an operation.
func findAPI(apiKey int16) (supportedAPI, bool) {
	for _, api := range supportedAPIs {
		if api.apiKey == apiKey {
			return api, true
		}
	}
	return supportedAPI{}, false
}

// isSupported reports whether we handle this version of this operation.
func isSupported(apiKey, version int16) bool {
	api, found := findAPI(apiKey)
	return found && version >= api.minVersion && version <= api.maxVersion
}

// isFlexible reports whether a request is in the flexible format. That is
// only known for a version we handle. A request in any other version is
// refused, and until then it is read as if it were in the old format, as
// Kafka does.
func isFlexible(apiKey, version int16) bool {
	api, _ := findAPI(apiKey)
	return isSupported(apiKey, version) && version >= api.flexibleFrom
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

	if header.flexible {
		// Flexible versions carry a few more fields. We do not use them yet,
		// but reading them checks that the request is well formed.
		r.string()           // the client library's name, e.g. "apache-kafka-java"
		r.string()           // the client library's version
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
	w := writer{flexible: version >= apiVersionsRange.flexibleFrom}

	// Response header: only the correlation ID. Other flexible responses also
	// carry tagged fields here, but ApiVersions never does, so that a client
	// can read the answer before it knows which versions the broker speaks.
	w.int32(correlationID)

	w.int16(errorCode)

	w.arrayLength(len(apis))
	for _, api := range apis {
		w.int16(api.apiKey)
		w.int16(api.minVersion)
		w.int16(api.maxVersion)
		w.noTaggedFields()
	}

	// Throttle time (added in version 1): how long the broker delayed this
	// client for sending too much. We never throttle, so it is always zero.
	if version >= 1 {
		w.int32(0)
	}
	w.noTaggedFields()

	return w.buf
}
