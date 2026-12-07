package waves

import "drillvector/internal/model"

// Wave-prefixed aliases and constructors for callers that prefer the explicit
// "Wave" vocabulary used by the operator-facing contracts. The canonical
// implementation lives in this package; these names are thin aliases/wrappers
// and carry no separate behavior.

type WaveFact = Fact
type WaveBook = Book
type WaveBookSnapshot = BookSnapshot
type WaveReceipt = Receipt
type WaveAnchor = Anchor
type WaveSpec = Spec
type WaveOptions = Options
type WaveResult = Result
type WaveReport = Report
type WaveCounts = Counts
type WaveLedger = Ledger
type WaveLedgerRecord = Record
type WaveStatus = Status
type WaveFactType = FactType

const (
	WaveStatusDeclared  Status = StatusDeclared
	WaveStatusStarted   Status = StatusStarted
	WaveStatusCompleted Status = StatusCompleted
	WaveStatusAborted   Status = StatusAborted

	WaveFactDeclared    FactType = FactDeclared
	WaveFactStarted     FactType = FactStarted
	WaveFactUnitStarted FactType = FactUnitStarted
	WaveFactEnded       FactType = FactEnded
	WaveFactAborted     FactType = FactAborted
)

// NewWaveBook is an alias for NewBook.
func NewWaveBook() *Book { return NewBook() }

// OpenWaveBook is an alias for OpenBook.
func OpenWaveBook(path string) (*Book, error) { return OpenBook(path) }

// NewWaveBookFromSpecs is an alias for NewBookFromSpecs.
func NewWaveBookFromSpecs(specs []Spec, source string) (*Book, error) {
	return NewBookFromSpecs(specs, source)
}

// AnalyzeWaves is the Wave-prefixed entry point; it delegates to Analyze.
func AnalyzeWaves(plan model.Plan, book BookSnapshot, evidence model.EvidenceSnapshot, opts Options) (*Report, error) {
	return Analyze(plan, book, evidence, opts)
}

// NewWaveLedger is an alias for NewLedger.
func NewWaveLedger() *Ledger { return NewLedger() }
