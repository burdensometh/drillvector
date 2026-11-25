package stats

import (
	"errors"
	"math"
	"math/rand"
	"sort"
)

func Mean(v []float64) (float64, error) {
	if len(v) == 0 {
		return 0, errors.New("mean of empty sample")
	}
	s := 0.0
	for _, x := range v {
		if math.IsNaN(x) || math.IsInf(x, 0) {
			return 0, errors.New("non-finite sample")
		}
		s += x
	}
	return s / float64(len(v)), nil
}
func Variance(v []float64) (float64, error) {
	if len(v) < 2 {
		return 0, errors.New("variance requires two samples")
	}
	m, err := Mean(v)
	if err != nil {
		return 0, err
	}
	s := 0.0
	for _, x := range v {
		d := x - m
		s += d * d
	}
	return s / float64(len(v)-1), nil
}
func Quantile(v []float64, q float64) (float64, error) {
	if len(v) == 0 {
		return 0, errors.New("quantile of empty sample")
	}
	if q < 0 || q > 1 {
		return 0, errors.New("quantile outside range")
	}
	x := append([]float64(nil), v...)
	sort.Float64s(x)
	if len(x) == 1 {
		return x[0], nil
	}
	p := q * float64(len(x)-1)
	lo := int(math.Floor(p))
	hi := int(math.Ceil(p))
	if lo == hi {
		return x[lo], nil
	}
	f := p - float64(lo)
	return x[lo]*(1-f) + x[hi]*f, nil
}

func WeightedMean(values, weights []float64) (float64, error) {
	if len(values) == 0 || len(values) != len(weights) {
		return 0, errors.New("weighted sample mismatch")
	}
	sum, w := 0.0, 0.0
	for i, x := range values {
		if weights[i] < 0 || math.IsNaN(weights[i]) {
			return 0, errors.New("invalid weight")
		}
		sum += x * weights[i]
		w += weights[i]
	}
	if w == 0 {
		return 0, errors.New("zero total weight")
	}
	return sum / w, nil
}

// DifferenceInDifferences returns (treatmentPost-treatmentPre) minus the
// equivalent control change.
func DifferenceInDifferences(tPre, tPost, cPre, cPost []float64) (float64, error) {
	a, e := Mean(tPre)
	if e != nil {
		return 0, e
	}
	b, e := Mean(tPost)
	if e != nil {
		return 0, e
	}
	c, e := Mean(cPre)
	if e != nil {
		return 0, e
	}
	d, e := Mean(cPost)
	if e != nil {
		return 0, e
	}
	return (b - a) - (d - c), nil
}

type Cluster struct {
	ID                       string
	TPre, TPost, CPre, CPost []float64
	Weight                   float64
}

func ClusterBootstrap(clusters []Cluster, iterations int, seed int64, level float64) (estimate, lower, upper float64, err error) {
	if len(clusters) < 2 {
		return 0, 0, 0, errors.New("bootstrap requires two clusters")
	}
	if iterations < 100 {
		return 0, 0, 0, errors.New("bootstrap requires at least 100 iterations")
	}
	if level <= 0 || level >= 1 {
		return 0, 0, 0, errors.New("invalid confidence level")
	}
	one := func(sample []Cluster) (float64, error) {
		vals := make([]float64, 0, len(sample))
		weights := make([]float64, 0, len(sample))
		for _, c := range sample {
			v, e := DifferenceInDifferences(c.TPre, c.TPost, c.CPre, c.CPost)
			if e != nil {
				return 0, e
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
	estimate, err = one(clusters)
	if err != nil {
		return 0, 0, 0, err
	}
	r := rand.New(rand.NewSource(seed))
	draws := make([]float64, 0, iterations)
	sample := make([]Cluster, len(clusters))
	for i := 0; i < iterations; i++ {
		for j := range sample {
			sample[j] = clusters[r.Intn(len(clusters))]
		}
		v, e := one(sample)
		if e != nil {
			return 0, 0, 0, e
		}
		draws = append(draws, v)
	}
	alpha := (1 - level) / 2
	lower, err = Quantile(draws, alpha)
	if err != nil {
		return 0, 0, 0, err
	}
	upper, err = Quantile(draws, 1-alpha)
	return
}

func NormalInterval(mean, variance float64, n int, level float64) (float64, float64, error) {
	if n < 2 {
		return 0, 0, errors.New("normal interval requires two samples")
	}
	if variance < 0 {
		return 0, 0, errors.New("negative variance")
	}
	z := 1.959963984540054
	if level == 0.90 {
		z = 1.6448536269514722
	} else if level == 0.99 {
		z = 2.5758293035489004
	} else if math.Abs(level-0.95) > 1e-9 {
		return 0, 0, errors.New("unsupported level")
	}
	half := z * math.Sqrt(variance/float64(n))
	return mean - half, mean + half, nil
}

func RelativeError(actual, expected float64) float64 {
	d := math.Abs(expected)
	if d < 1e-12 {
		return math.Abs(actual - expected)
	}
	return math.Abs(actual-expected) / d
}
