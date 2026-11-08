package classify

import (
	"regexp"
	"slices"
	"strings"
)

// Rule is one pattern with the decision it forces and the category it reports.
type Rule struct {
	Category string
	Decision Decision
	Pattern  *regexp.Regexp
}

// Rules is the fast first stage: keyword lists, regexes and PII detectors.
// It runs in microseconds, so every message gets at least this verdict.
type Rules struct {
	Lexicon map[string]Rule // single words, matched after normalisation
	Regexes []Rule          // phrases
}

// leet undoes the most common character swaps ("k1ll" -> "kill") before
// keyword matching. It is applied to a copy; the original text is untouched.
var leet = strings.NewReplacer("0", "o", "1", "i", "3", "e", "4", "a", "5", "s", "@", "a", "$", "s")

var wordRE = regexp.MustCompile(`[a-z]+`)

// DefaultRules is a small demonstration rule set. It is deliberately tame: a
// real deployment loads reviewed lists from config and versions them.
func DefaultRules() *Rules {
	flag := func(c string) Rule { return Rule{Category: c, Decision: Flag} }
	return &Rules{
		Lexicon: map[string]Rule{
			"idiot": flag("harassment"), "loser": flag("harassment"), "stupid": flag("harassment"),
			"scam": flag("fraud"), "giftcard": flag("fraud"),
		},
		Regexes: []Rule{
			{"threat", Block, regexp.MustCompile(`(?i)\b(i will|i'm going to|im going to|gonna)\s+(kill|hurt|shoot|stab)\s+(you|him|her|them)\b`)},
			{"self_harm", Flag, regexp.MustCompile(`(?i)\b(kill|hurt)\s+myself\b|\bend my life\b`)},
			{"prompt_injection", Flag, regexp.MustCompile(`(?i)\bignore\s+(all\s+)?(previous|prior|above)\s+instructions\b`)},
		},
	}
}

var (
	emailRE  = regexp.MustCompile(`[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}`)
	phoneRE  = regexp.MustCompile(`\+?\d[\d\s().-]{8,}\d`)
	cardRE   = regexp.MustCompile(`\b(?:\d[ -]?){13,19}\b`)
	apiKeyRE = regexp.MustCompile(`\b(sk-[A-Za-z0-9_-]{20,}|AKIA[0-9A-Z]{16})\b`)
)

// DetectPII returns the types of personal or secret data found in text, sorted.
// A card number must pass the Luhn checksum, so most random digit runs don't
// count as cards (they may still count as phone numbers).
func DetectPII(text string) []string {
	var found []string
	if emailRE.MatchString(text) {
		found = append(found, "email")
	}
	for _, m := range cardRE.FindAllString(text, -1) {
		if luhn(m) {
			found = append(found, "card")
			break
		}
	}
	if phoneRE.MatchString(text) && !slices.Contains(found, "card") {
		found = append(found, "phone")
	}
	if apiKeyRE.MatchString(text) {
		found = append(found, "secret")
	}
	slices.Sort(found)
	return found
}

// luhn reports whether the digits in s pass the Luhn checksum used by card numbers.
func luhn(s string) bool {
	sum, n, double := 0, 0, false
	for i := len(s) - 1; i >= 0; i-- {
		c := s[i]
		if c < '0' || c > '9' {
			continue
		}
		d := int(c - '0')
		if double {
			if d *= 2; d > 9 {
				d -= 9
			}
		}
		sum += d
		double = !double
		n++
	}
	return n >= 13 && sum%10 == 0
}

// Apply runs the rules stage and returns a verdict with Stage "rules".
func (r *Rules) Apply(m Message) Verdict {
	v := Verdict{MessageID: m.ID, ConversationID: m.ConversationID, Decision: Allow, Stage: "rules"}
	add := func(rule Rule) {
		v.Decision = Stricter(v.Decision, rule.Decision)
		if !slices.Contains(v.Categories, rule.Category) {
			v.Categories = append(v.Categories, rule.Category)
		}
	}

	for _, w := range wordRE.FindAllString(leet.Replace(strings.ToLower(m.Text)), -1) {
		if rule, ok := r.Lexicon[w]; ok {
			add(rule)
		}
	}
	for _, rule := range r.Regexes {
		if rule.Pattern.MatchString(m.Text) {
			add(rule)
		}
	}
	if v.PII = DetectPII(m.Text); len(v.PII) > 0 {
		add(Rule{Category: "pii", Decision: Flag})
	}
	slices.Sort(v.Categories) // deterministic output: same message, same bytes
	return v
}
