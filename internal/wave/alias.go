// Package wave is a compatibility alias surface for the gradual rollout wave
// engine implemented in package drillvector/internal/waves. It re-exports the
// same immutable-fact book, resolver, cohort analyzer, report and ledger under
// both the short (wave.Wave) and explicit (wave.WaveReport) vocabularies.
package wave

import (
	"drillvector/internal/model"
	"drillvector/internal/waves"
)

// Core domain types.
type Wave = waves.Wave
type Fact = waves.Fact
type WaveFact = waves.Fact
type Status = waves.Status
type WaveStatus = waves.Status
type FactType = waves.FactType
type WaveFactType = waves.FactType
type Anchor = waves.Anchor
type WaveAnchor = waves.Anchor
type Spec = waves.Spec
type WaveSpec = waves.Spec

// Book and snapshots.
type Book = waves.Book
type WaveBook = waves.Book
type Snapshot = waves.BookSnapshot
type BookSnapshot = waves.BookSnapshot
type WaveBookSnapshot = waves.BookSnapshot
type Receipt = waves.Receipt
type WaveReceipt = waves.Receipt

// Analysis types.
type Options = waves.Options
type WaveOptions = waves.Options
type Result = waves.Result
type WaveResult = waves.Result
type Report = waves.Report
type WaveReport = waves.Report
type Counts = waves.Counts
type WaveCounts = waves.Counts
type Engine = waves.Engine

// Ledger.
type Ledger = waves.Ledger
type WaveLedger = waves.Ledger
type Record = waves.Record
type WaveRecord = waves.Record

// Lifecycle status constants.
const (
	StatusDeclared  = waves.StatusDeclared
	StatusStarted   = waves.StatusStarted
	StatusCompleted = waves.StatusCompleted
	StatusAborted   = waves.StatusAborted

	WaveStatusDeclared  = waves.StatusDeclared
	WaveStatusStarted   = waves.StatusStarted
	WaveStatusCompleted = waves.StatusCompleted
	WaveStatusAborted   = waves.StatusAborted
)

// Fact type constants.
const (
	FactDeclared    = waves.FactDeclared
	FactStarted     = waves.FactStarted
	FactUnitStarted = waves.FactUnitStarted
	FactEnded       = waves.FactEnded
	FactAborted     = waves.FactAborted

	WaveFactDeclared    = waves.FactDeclared
	WaveFactStarted     = waves.FactStarted
	WaveFactUnitStarted = waves.FactUnitStarted
	WaveFactEnded       = waves.FactEnded
	WaveFactAborted     = waves.FactAborted
)

// Constructors and entry points.
func NewBook() *waves.Book                          { return waves.NewBook() }
func NewWaveBook() *waves.Book                      { return waves.NewBook() }
func OpenBook(path string) (*waves.Book, error)     { return waves.OpenBook(path) }
func OpenWaveBook(path string) (*waves.Book, error) { return waves.OpenBook(path) }

func NewBookFromSpecs(specs []waves.Spec, source string) (*waves.Book, error) {
	return waves.NewBookFromSpecs(specs, source)
}
func NewWaveBookFromSpecs(specs []WaveSpec, source string) (*waves.Book, error) {
	return waves.NewBookFromSpecs(specs, source)
}

func Resolve(book waves.BookSnapshot, evidence model.EvidenceSnapshot) ([]waves.Wave, error) {
	return waves.Resolve(book, evidence)
}
func ResolveWaves(book waves.BookSnapshot, evidence model.EvidenceSnapshot) ([]waves.Wave, error) {
	return waves.Resolve(book, evidence)
}

func Analyze(plan model.Plan, book waves.BookSnapshot, evidence model.EvidenceSnapshot, opts waves.Options) (*waves.Report, error) {
	return waves.Analyze(plan, book, evidence, opts)
}
func AnalyzeWaves(plan model.Plan, book waves.BookSnapshot, evidence model.EvidenceSnapshot, opts waves.Options) (*waves.Report, error) {
	return waves.Analyze(plan, book, evidence, opts)
}

func NewLedger() *waves.Ledger     { return waves.NewLedger() }
func NewWaveLedger() *waves.Ledger { return waves.NewLedger() }
