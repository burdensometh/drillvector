package stats

import (
	"errors"
	"math"
)

// NormalQuantile returns the standard-normal quantile for p in (0,1) using
// Peter Acklam's rational approximation. The absolute error is below ~1.2e-9,
// which is ample for confidence-interval construction and keeps the method
// deterministic (no table lookup or RNG).
func NormalQuantile(p float64) float64 {
	if p <= 0 || p >= 1 {
		if p == 0 {
			return math.Inf(-1)
		}
		if p == 1 {
			return math.Inf(1)
		}
		return math.NaN()
	}
	// Coefficients for the central region.
	a := []float64{-3.969683028665376e+01, 2.209460984245205e+02, -2.759285104469687e+02, 1.383577518672690e+02, -3.066479806614716e+01, 2.506628277459239e+00}
	b := []float64{-5.447609879822406e+01, 1.615858368580409e+02, -1.556989798598866e+02, 6.680131188771972e+01, -1.328068155288572e+01}
	// Coefficients for the tails.
	c := []float64{-7.784894002430293e-03, -3.223964580411365e-01, -2.400758277161838e+00, -2.549732539343734e+00, 4.374664141464968e+00, 2.938163982698783e+00}
	d := []float64{7.784695709041462e-03, 3.224671290700398e-01, 2.445134137142996e+00, 3.754408661907416e+00}
	plow := 0.02425
	phigh := 1 - plow
	var q, r float64
	if p < plow {
		q = math.Sqrt(-2 * math.Log(p))
		return (((((c[0]*q+c[1])*q+c[2])*q+c[3])*q+c[4])*q + c[5]) /
			((((d[0]*q+d[1])*q+d[2])*q+d[3])*q + 1)
	}
	if p <= phigh {
		q = p - 0.5
		r = q * q
		return (((((a[0]*r+a[1])*r+a[2])*r+a[3])*r+a[4])*r + a[5]) * q /
			(((((b[0]*r+b[1])*r+b[2])*r+b[3])*r+b[4])*r + 1)
	}
	q = math.Sqrt(-2 * math.Log(1-p))
	return -(((((c[0]*q+c[1])*q+c[2])*q+c[3])*q+c[4])*q + c[5]) /
		((((d[0]*q+d[1])*q+d[2])*q+d[3])*q + 1)
}

// ClusterDiD returns the per-cluster stratified difference-in-differences.
func ClusterDiD(c Cluster) (float64, error) {
	return DifferenceInDifferences(c.TPre, c.TPost, c.CPre, c.CPost)
}

// ClusterNormal builds a normal-approximation confidence interval from the
// independent cluster-level DiD estimates. The point estimate is the equally
// weighted mean of cluster effects (the same aggregation as
// IndependentReference); the standard error uses the sample variance across
// clusters with n-1 denominator. It is deterministic and seed-independent.
func ClusterNormal(clusters []Cluster, level float64) (estimate, lower, upper float64, err error) {
	if len(clusters) < 2 {
		return 0, 0, 0, errors.New("normal interval requires two clusters")
	}
	if level <= 0 || level >= 1 {
		return 0, 0, 0, errors.New("invalid confidence level")
	}
	values := make([]float64, 0, len(clusters))
	for _, c := range clusters {
		v, e := ClusterDiD(c)
		if e != nil {
			return 0, 0, 0, e
		}
		values = append(values, v)
	}
	estimate, err = Mean(values)
	if err != nil {
		return 0, 0, 0, err
	}
	variance, err := Variance(values)
	if err != nil {
		return 0, 0, 0, err
	}
	z := NormalQuantile(1 - (1-level)/2)
	half := z * math.Sqrt(variance/float64(len(values)))
	return estimate, estimate - half, estimate + half, nil
}

// ClusterBootstrapPoint returns the deterministic weighted point estimate used
// by the cluster bootstrap: the weighted mean of per-cluster DiD with each
// cluster's post-window observation weight.
func ClusterBootstrapPoint(clusters []Cluster) (float64, error) {
	vals := make([]float64, 0, len(clusters))
	weights := make([]float64, 0, len(clusters))
	for _, c := range clusters {
		v, err := ClusterDiD(c)
		if err != nil {
			return 0, err
		}
		w := c.Weight
		if w <= 0 {
			w = 1
		}
		vals = append(vals, v)
		weights = append(weights, w)
	}
	return WeightedMean(vals, weights)
}
