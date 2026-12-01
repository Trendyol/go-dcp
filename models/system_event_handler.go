package models

// SystemEventHandler receives Couchbase scope and collection lifecycle events
// deduplicated once per ManifestUID across all vBuckets.
//
// Embed EmptySystemEventHandler to implement only the callbacks you care about.
// Offsets for system events are managed automatically by go-dcp; callbacks do
// not need to call Ack().
type SystemEventHandler interface {
	OnCollectionCreated(event DcpCollectionCreation)
	OnCollectionDeleted(event DcpCollectionDeletion)
	OnCollectionFlushed(event DcpCollectionFlush)
	OnCollectionModified(event DcpCollectionModification)
	OnScopeCreated(event DcpScopeCreation)
	OnScopeDeleted(event DcpScopeDeletion)
}

type EmptySystemEventHandler struct{}

func (h *EmptySystemEventHandler) OnCollectionCreated(_ DcpCollectionCreation)      {}
func (h *EmptySystemEventHandler) OnCollectionDeleted(_ DcpCollectionDeletion)      {}
func (h *EmptySystemEventHandler) OnCollectionFlushed(_ DcpCollectionFlush)         {}
func (h *EmptySystemEventHandler) OnCollectionModified(_ DcpCollectionModification) {}
func (h *EmptySystemEventHandler) OnScopeCreated(_ DcpScopeCreation)                {}
func (h *EmptySystemEventHandler) OnScopeDeleted(_ DcpScopeDeletion)                {}

var DefaultSystemEventHandler SystemEventHandler = &EmptySystemEventHandler{}
