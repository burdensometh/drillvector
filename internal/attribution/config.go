package attribution

import (
	"drillvector/internal/model"
)

type resolvedConfig struct {
	Identity       model.AnalysisIdentity
	IdentityDigest string
	MethodLabel    string
}

// resolveConfig normalizes the effective options and builds the complete
// AnalysisIdentity. The identity is the sole key for receipt reuse and the
// basis for revision comparison.
func resolveConfig(plan model.Plan, snapshot model.EvidenceSnapshot, opts Options) (resolvedConfig, error) {
	o := opts
	if o.Confidence == 0 {
		o.Confidence = .95
	}
	if o.BootstrapIterations == 0 {
		o.BootstrapIterations = 1000
	}
	if o.MinimumPerCohort == 0 {
		o.MinimumPerCohort = 2
	}

	// Estimator identity. An entirely empty selector is the frozen baseline
	// method (historical label + v1). Any explicit name is parsed strictly;
	// unknown names are rejected later by the registry (no default fallback).
	estName, estVer := o.estimatorSelector()
	legacyEstimator := estName == "" && estVer == ""
	var estRef model.MethodRef
	methodLabel := estName
	if legacyEstimator {
		estRef = model.MethodRef{Name: model.EstimatorLegacyDiDBootstrap, Version: model.VersionV1}
		methodLabel = model.EstimatorLegacyDiDBootstrap
	} else {
		estRef = model.ParseMethodRef(estName, estVer)
		methodLabel = estRef.Name
	}

	// Exclusion rules are captured verbatim (normalized defaults only).
	rules := model.ExclusionRules{
		ExcludeUnassigned:      true,
		ExcludeOverlap:         o.ExcludeOverlap,
		DeduplicateRetries:     o.DeduplicateRetries,
		MinimumPerCohort:       o.MinimumPerCohort,
		MinExposureProbability: o.MinExposureProbability,
		RejectAnyOverlap:       o.RejectAnyOverlap,
		AllowSamePerturbation:  o.AllowSamePerturbation,
		RequireEvidence:        o.RequireEvidence,
	}

	// Strategy identity. Empty selector reproduces the baseline mapping:
	// the legacy overlap heuristic when ExcludeOverlap is enabled, else no
	// unit-level exclusion.
	stratName, stratVer := o.strategySelector()
	legacyStrategy := stratName == "" && stratVer == ""
	var stratRef model.MethodRef
	if legacyStrategy {
		if o.ExcludeOverlap {
			stratRef = model.MethodRef{Name: model.StrategyLegacyOverlap, Version: model.VersionV1}
		} else {
			stratRef = model.MethodRef{Name: model.StrategyNone, Version: model.VersionV1}
		}
	} else {
		stratRef = model.ParseMethodRef(stratName, stratVer)
	}
	rules.Contamination = stratRef

	// Strategy-specific effective defaults are part of the identity so that
	// an omitted threshold and an explicit threshold are never conflated.
	if stratRef.Name == model.StrategyTopologyExposure && rules.MinExposureProbability == 0 {
		rules.MinExposureProbability = 1.0
	}
	if stratRef.Name == model.StrategyLegacyOverlap {
		rules.ExcludeOverlap = true
	}

	id := model.AnalysisIdentity{
		SchemaVersion:       model.IdentitySchemaVersion,
		PlanID:              plan.ID,
		PlanRevision:        plan.Revision,
		TopologyRevision:    plan.TopologyRevision,
		EvidenceGeneration:  snapshot.Generation,
		Metric:              plan.Metric,
		PreWindow:           o.PreWindow,
		PostWindow:          o.PostWindow,
		Estimator:           estRef,
		Confidence:          o.Confidence,
		BootstrapIterations: o.BootstrapIterations,
		Seed:                o.Seed,
		Exclusions:          rules,
	}
	digest, err := id.Digest()
	if err != nil {
		return resolvedConfig{}, err
	}
	return resolvedConfig{Identity: id, IdentityDigest: digest, MethodLabel: methodLabel}, nil
}

// IdentityOf resolves the normalized identity for an Options value without
// running the analysis. It is the public-ish helper used by the replay ledger
// and verifier tooling.
func IdentityOf(plan model.Plan, snapshot model.EvidenceSnapshot, opts Options) (model.AnalysisIdentity, string, error) {
	cfg, err := resolveConfig(plan, snapshot, opts)
	if err != nil {
		return model.AnalysisIdentity{}, "", err
	}
	return cfg.Identity, cfg.IdentityDigest, nil
}
