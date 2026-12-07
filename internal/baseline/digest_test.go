package baseline

import (
	"reflect"
	"testing"
)

func TestDigestViewCoversReport(t *testing.T) {
	reportFields := map[string]bool{}
	for _, f := range reflect.VisibleFields(reflect.TypeOf(CorrectionReport{})) {
		reportFields[f.Name] = true
	}
	viewFields := map[string]bool{}
	for _, f := range reflect.VisibleFields(reflect.TypeOf(digestableReport{})) {
		viewFields[f.Name] = true
	}
	// Receipt metadata is deliberately outside the recomputable digest.
	delete(reportFields, "CreatedAt")
	delete(reportFields, "Digest")
	if len(reportFields) != len(viewFields) {
		t.Fatalf("field count mismatch: report=%v view=%v", reportFields, viewFields)
	}
	for name := range reportFields {
		if !viewFields[name] {
			t.Fatalf("CorrectionReport field %q is missing from digestableReport", name)
		}
	}
	for name := range viewFields {
		if !reportFields[name] {
			t.Fatalf("digestableReport has extra field %q", name)
		}
	}
}
