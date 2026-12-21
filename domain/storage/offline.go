package storage

// ObjectMetadata is the authoritative identity and digest of a ready object
// used by the offline transfer workflow.
type ObjectMetadata struct {
	Key         string
	Size        int64
	SHA256      []byte
	ContentType string
}
