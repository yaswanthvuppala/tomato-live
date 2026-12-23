package tracking

import "math"

const (
	earthRadiusKm      = 6371.0
	DefaultAvgSpeedKmh = 22.0
)

// HaversineDistanceKm computes the great-circle distance in kilometers between two WGS-84 coordinates.
func HaversineDistanceKm(lat1, lng1, lat2, lng2 float64) float64 {
	dLat := degreesToRadians(lat2 - lat1)
	dLng := degreesToRadians(lng2 - lng1)
	lat1Rad := degreesToRadians(lat1)
	lat2Rad := degreesToRadians(lat2)

	sinLat := math.Sin(dLat / 2)
	sinLng := math.Sin(dLng / 2)
	a := sinLat*sinLat + math.Cos(lat1Rad)*math.Cos(lat2Rad)*sinLng*sinLng
	// Clamp to [0, 1] so floating-point overshoot at antipodal points never yields NaN.
	if a < 0 {
		a = 0
	} else if a > 1 {
		a = 1
	}

	c := 2 * math.Atan2(math.Sqrt(a), math.Sqrt(1-a))
	return earthRadiusKm * c
}

// ComputeETASeconds estimates travel time in seconds at avgSpeedKmh (falling back to 22 km/h if <= 0).
func ComputeETASeconds(distanceKm, avgSpeedKmh float64) int {
	if math.IsNaN(distanceKm) || distanceKm <= 0 {
		return 0
	}
	if math.IsNaN(avgSpeedKmh) || avgSpeedKmh <= 0 {
		avgSpeedKmh = DefaultAvgSpeedKmh
	}
	return int(math.Ceil((distanceKm / avgSpeedKmh) * 3600.0))
}

func degreesToRadians(deg float64) float64 {
	return deg * math.Pi / 180.0
}

func round3(v float64) float64 {
	return math.Round(v*1000) / 1000
}
