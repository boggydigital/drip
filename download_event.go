package drip

// DownloadEventType identifies the kind of a [DownloadEvent].
type DownloadEventType int

// Download event types.
const (
	// default value
	DetUnknown DownloadEventType = iota
	// probe sent
	DetResolving
	// remote facts and Response known
	DetResolved
	// transfer begins at offset 0
	DetStarting
	// transfer begins at offset DownloadedBytes > 0
	DetResuming
	// server ignored the range; DownloadedBytes reset to 0
	DetRestarting
	// batch-aggregate progress (Index -1), on the EventsEverySeconds tick
	DetDownloading
	// terminal: file is at the final path
	DetCompleted
	// terminal: existing file is valid
	DetValidFileExists
	// terminal: file exists, no checks possible
	DetExistsUnverified
	// terminal
	DetError
)

// DownloadEvent is one step of a download within a batch.
type DownloadEvent struct {
	// Type identifies the event.
	Type DownloadEventType
	// Index is the position of this event's download in the reqs slice passed
	// to Download; -1 for the batch-aggregate DetDownloading event, which
	// belongs to no single download.
	Index int
	// Request is the request this download is executing; the same pointer for
	// every event of the download, and nil for the aggregate DetDownloading
	// event. Read-only.
	Request *DownloadRequest
	// Response is what the download learned about the remote resource; nil
	// until DetResolved, and nil for the aggregate DetDownloading event.
	// Read-only.
	Response *DownloadResponse
	// DownloadedBytes is the bytes on disk for this target (see each
	// event); for the aggregate DetDownloading event it is the total
	// across all downloads.
	DownloadedBytes int64
	// TotalBytes is the total size; -1 when unknown.
	TotalBytes int64
	// Error is non-nil only when Type is DetError; it is one of the errors
	// defined in errors.go, with the cause stated in the message.
	Error error
}

// terminalType reports whether t is a terminal event type.
func terminalType(t DownloadEventType) bool {
	switch t {
	case DetCompleted, DetValidFileExists, DetExistsUnverified, DetError:
		return true
	default:
		return false
	}
}
