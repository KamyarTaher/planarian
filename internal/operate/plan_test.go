package operate

import "testing"

func TestDecideTakesTheLeastThatBearsIt(t *testing.T) {
	made := func(name string, cost int, most, p99, spread float64) Choice {
		return Choice{Name: name, Cost: cost, Most: most, P99: p99, Meets: p99 <= 2000, Spread: spread}
	}
	for _, c := range []struct {
		name    string
		choices []Choice
		do      string
		certain bool
	}{
		{"all bear it", []Choice{made("leave", 2, 90, 900, 1.1), made("more", 3, 95, 800, 1.1), made("split", 4, 180, 400, 1.1)}, "leave", true},
		{"only the split does", []Choice{made("leave", 2, 90, 9000, 1.1), made("more", 3, 95, 8000, 1.1), made("split", 4, 180, 400, 1.1)}, "split", true},
		{"none does", []Choice{made("leave", 2, 90, 9000, 1.1), made("split", 4, 180, 4000, 1.1)}, "", true},
		{"the rounds differ", []Choice{made("leave", 2, 90, 900, 1.6), made("split", 4, 180, 400, 1.1)}, "", false},
		{"the cheapest comes last", []Choice{made("split", 4, 180, 400, 1.1), made("leave", 2, 90, 900, 1.1)}, "leave", true},
	} {
		do, why, certain := Decide(c.choices, 2000)
		if do != c.do || certain != c.certain || why == "" {
			t.Errorf("%s: %q (certain %v), because %s", c.name, do, certain, why)
		}
	}
}
