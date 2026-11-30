package testutil

import (
	"context"
	"io"
	"strings"
	"sync"
	"sync/atomic"
)

// DefaultListPageSize models standard S3 ListObjectsV2 pagination (1,000 keys per page).
const DefaultListPageSize = 1000

// RequestStats summarizes store operations observed by a RequestMeter.
type RequestStats struct {
	Puts          int64
	Gets          int64
	Exists        int64
	Lists         int64
	PrefixLists   int64
	Deletes       int64
	CAS           int64
	ReadRanges    int64
	ReaderAts     int64
	ReadAts       int64
	ListPages     int64
	ListedKeys    int64
	PrefixPages   int64
	PutBytes      int64
	GetBytes      int64
	MetadataGets  int64
	MetadataBytes int64
	DataGets      int64
	DataBytes     int64
	PeakInFlight  int64
	PeakGetFlight int64
}

// TotalRequests returns the sum of logical store requests, counting paginated
// List and ListPrefixes responses as ListPages and PrefixPages requests, and
// each ReadAt on a returned ReaderAt as one request.
func (s RequestStats) TotalRequests() int64 {
	return s.Puts + s.Gets + s.Exists + s.ListPages + s.PrefixPages + s.Deletes + s.CAS +
		s.ReadRanges + s.ReaderAts + s.ReadAts
}

// prefixLister mirrors lode.PrefixLister.
type prefixLister interface {
	ListPrefixes(ctx context.Context, prefix string) ([]string, error)
}

// meteredStore is the method set a RequestMeter forwards to.
type meteredStore interface {
	rangeStore
	prefixLister
}

// RequestMeter wraps a Store and records operation counts, simulated list
// pagination, transferred metadata and data bytes, and peak concurrent
// in-flight operations. A Get stays in flight until its body is closed.
type RequestMeter struct {
	inner    meteredStore
	pageSize int

	inFlight    atomic.Int64
	getInFlight atomic.Int64

	mu     sync.Mutex
	stats  RequestStats
	onCall func(op, key string)
}

// NewRequestMeter wraps inner, which must implement Store, CompareAndSwap, and
// ListPrefixes, so that a metered store takes the same discovery paths as the
// store it wraps. Memory, FS, and s3.Store implement all three.
func NewRequestMeter(inner Store) *RequestMeter {
	cw, ok := inner.(conditionalWriter)
	if !ok {
		panic("testutil: NewRequestMeter requires a store with CompareAndSwap")
	}
	pl, ok := inner.(prefixLister)
	if !ok {
		panic("testutil: NewRequestMeter requires a store with ListPrefixes")
	}
	return &RequestMeter{
		inner: struct {
			Store
			conditionalWriter
			prefixLister
		}{inner, cw, pl},
		pageSize: DefaultListPageSize,
	}
}

// SetPageSize overrides the simulated list page size (must be positive).
func (m *RequestMeter) SetPageSize(n int) {
	if n <= 0 {
		panic("testutil: page size must be positive")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.pageSize = n
}

// SetOnCall registers an optional hook invoked while an operation is in flight.
func (m *RequestMeter) SetOnCall(fn func(op, key string)) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.onCall = fn
}

// Reset clears recorded statistics while preserving configuration.
func (m *RequestMeter) Reset() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.stats = RequestStats{}
}

// Snapshot returns a copy of the accumulated statistics.
func (m *RequestMeter) Snapshot() RequestStats {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.stats
}

// Measure resets the meter, runs fn, and returns the resulting statistics.
func (m *RequestMeter) Measure(fn func()) RequestStats {
	m.Reset()
	fn()
	return m.Snapshot()
}

func (m *RequestMeter) enter(op, key string, isGet bool) func() {
	cur := m.inFlight.Add(1)
	var getCur int64
	if isGet {
		getCur = m.getInFlight.Add(1)
	}

	m.mu.Lock()
	if cur > m.stats.PeakInFlight {
		m.stats.PeakInFlight = cur
	}
	if getCur > m.stats.PeakGetFlight {
		m.stats.PeakGetFlight = getCur
	}
	hook := m.onCall
	m.mu.Unlock()

	if hook != nil {
		hook(op, key)
	}
	return func() {
		if isGet {
			m.getInFlight.Add(-1)
		}
		m.inFlight.Add(-1)
	}
}

// addRead records n bytes read from an object in the metadata or data
// category, as well as in GetBytes.
func (m *RequestMeter) addRead(meta bool, n int) {
	if n <= 0 {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.stats.GetBytes += int64(n)
	if meta {
		m.stats.MetadataBytes += int64(n)
	} else {
		m.stats.DataBytes += int64(n)
	}
}

func (m *RequestMeter) pages(n int) int64 {
	if n == 0 {
		return 1
	}
	// 1 + (n-1)/size is ceil(n/size) without the n+size-1 sum, which
	// overflows for a page size near math.MaxInt.
	return int64(1 + (n-1)/m.pageSize)
}

func isMetadataKey(key string) bool {
	return strings.HasSuffix(key, "/manifest.json") ||
		strings.HasSuffix(key, "/reference") ||
		strings.HasSuffix(key, "/latest") ||
		key == "latest" ||
		strings.HasSuffix(key, "/index-complete.json") ||
		strings.Contains(key, "/expired/") ||
		strings.Contains(key, "/staged/") ||
		strings.Contains(key, "/aborted/")
}

// Put records a Put call and counts payload bytes as the inner store reads
// them, so the payload is streamed rather than buffered.
func (m *RequestMeter) Put(ctx context.Context, path string, r io.Reader) error {
	done := m.enter("Put", path, false)
	defer done()

	m.mu.Lock()
	m.stats.Puts++
	m.mu.Unlock()

	return m.inner.Put(ctx, path, &countingReader{r: r, meter: m})
}

// Get records a Get call and tracks bytes read from the returned ReadCloser.
// The Get stays in flight until the returned body is closed.
func (m *RequestMeter) Get(ctx context.Context, path string) (io.ReadCloser, error) {
	done := m.enter("Get", path, true)

	meta := isMetadataKey(path)
	m.mu.Lock()
	m.stats.Gets++
	if meta {
		m.stats.MetadataGets++
	} else {
		m.stats.DataGets++
	}
	m.mu.Unlock()

	rc, err := m.inner.Get(ctx, path)
	if err != nil {
		done()
		return nil, err
	}
	return &meteredReadCloser{rc: rc, meter: m, meta: meta, done: done}, nil
}

// Exists records an Exists call.
func (m *RequestMeter) Exists(ctx context.Context, path string) (bool, error) {
	done := m.enter("Exists", path, false)
	defer done()

	m.mu.Lock()
	m.stats.Exists++
	m.mu.Unlock()

	return m.inner.Exists(ctx, path)
}

// List records a List call, returned key count, and simulated page count.
func (m *RequestMeter) List(ctx context.Context, prefix string) ([]string, error) {
	done := m.enter("List", prefix, false)
	defer done()

	keys, err := m.inner.List(ctx, prefix)
	m.mu.Lock()
	m.stats.Lists++
	m.stats.ListedKeys += int64(len(keys))
	m.stats.ListPages += m.pages(len(keys))
	m.mu.Unlock()

	return keys, err
}

// ListPrefixes records a ListPrefixes call and its simulated page count.
func (m *RequestMeter) ListPrefixes(ctx context.Context, prefix string) ([]string, error) {
	done := m.enter("ListPrefixes", prefix, false)
	defer done()

	prefixes, err := m.inner.ListPrefixes(ctx, prefix)
	m.mu.Lock()
	m.stats.PrefixLists++
	m.stats.PrefixPages += m.pages(len(prefixes))
	m.mu.Unlock()

	return prefixes, err
}

// Delete records a Delete call.
func (m *RequestMeter) Delete(ctx context.Context, path string) error {
	done := m.enter("Delete", path, false)
	defer done()

	m.mu.Lock()
	m.stats.Deletes++
	m.mu.Unlock()

	return m.inner.Delete(ctx, path)
}

// CompareAndSwap records a CompareAndSwap call.
func (m *RequestMeter) CompareAndSwap(ctx context.Context, path, expected, replacement string) error {
	done := m.enter("CompareAndSwap", path, false)
	defer done()

	m.mu.Lock()
	m.stats.CAS++
	m.mu.Unlock()

	return m.inner.CompareAndSwap(ctx, path, expected, replacement)
}

// ReadRange records a ReadRange call and the returned bytes in the metadata or
// data category.
func (m *RequestMeter) ReadRange(ctx context.Context, path string, offset, length int64) ([]byte, error) {
	done := m.enter("ReadRange", path, false)
	defer done()

	data, err := m.inner.ReadRange(ctx, path, offset, length)
	m.mu.Lock()
	m.stats.ReadRanges++
	m.mu.Unlock()
	m.addRead(isMetadataKey(path), len(data))

	return data, err
}

// ReaderAt records a ReaderAt call and returns a ReaderAt that records each
// ReadAt as a request, with its bytes in the metadata or data category.
func (m *RequestMeter) ReaderAt(ctx context.Context, path string) (io.ReaderAt, error) {
	done := m.enter("ReaderAt", path, false)
	defer done()

	m.mu.Lock()
	m.stats.ReaderAts++
	m.mu.Unlock()

	ra, err := m.inner.ReaderAt(ctx, path)
	if err != nil {
		return nil, err
	}
	metered := &meteredReaderAt{ra: ra, meter: m, path: path, meta: isMetadataKey(path)}
	if c, ok := ra.(io.Closer); ok {
		// Preserve the optional closer (an *os.File on FS) so callers can
		// release what the inner store opened.
		return &meteredReaderAtCloser{meteredReaderAt: metered, closer: c}, nil
	}
	return metered, nil
}

type countingReader struct {
	r     io.Reader
	meter *RequestMeter
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	if n > 0 {
		c.meter.mu.Lock()
		c.meter.stats.PutBytes += int64(n)
		c.meter.mu.Unlock()
	}
	return n, err
}

type meteredReadCloser struct {
	rc    io.ReadCloser
	meter *RequestMeter
	meta  bool
	done  func()
	once  sync.Once
}

func (r *meteredReadCloser) Read(p []byte) (int, error) {
	n, err := r.rc.Read(p)
	r.meter.addRead(r.meta, n)
	return n, err
}

// Close closes the body, then ends the Get's in-flight interval, so a Close
// that blocks still counts as an overlapping operation.
func (r *meteredReadCloser) Close() error {
	err := r.rc.Close()
	r.once.Do(r.done)
	return err
}

type meteredReaderAt struct {
	ra    io.ReaderAt
	meter *RequestMeter
	path  string
	meta  bool
}

func (r *meteredReaderAt) ReadAt(p []byte, off int64) (int, error) {
	done := r.meter.enter("ReadAt", r.path, false)
	defer done()

	r.meter.mu.Lock()
	r.meter.stats.ReadAts++
	r.meter.mu.Unlock()

	n, err := r.ra.ReadAt(p, off)
	r.meter.addRead(r.meta, n)
	return n, err
}

type meteredReaderAtCloser struct {
	*meteredReaderAt
	closer io.Closer
}

func (r *meteredReaderAtCloser) Close() error {
	return r.closer.Close()
}
