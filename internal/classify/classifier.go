package classify

import (
	"context"
	"errors"
	"slices"
	"time"
)

// Classifier runs the rules stage, then the model stage within a budget.
type Classifier struct {
	Rules  *Rules
	Model  Model         // nil: rules only
	Budget time.Duration // how long the model stage may take per message
}

// Classify always returns a verdict, and returns within roughly Budget.
//
//   - Rules say block: done. A known-bad message doesn't need a model call.
//   - Otherwise the model is asked, with a deadline of Budget.
//   - Model slow, down or nonsensical: the rules verdict is returned, marked
//     Degraded. A slow dependency costs accuracy, never availability.
//   - Model answered: the stricter of the two decisions wins. The model can
//     escalate a verdict but never relax one, so a message that talks the
//     model into saying "allow" still gets the rules' "flag".
func (c *Classifier) Classify(ctx context.Context, m Message) Verdict {
	v := c.Rules.Apply(m)
	if c.Model == nil || v.Decision == Block {
		return v
	}

	ctx, cancel := context.WithTimeout(ctx, c.Budget)
	defer cancel()
	res, err := c.Model.Classify(ctx, m.Text)
	if err != nil {
		v.Degraded = true
		v.DegradedReason = "model_error"
		if errors.Is(err, context.DeadlineExceeded) {
			v.DegradedReason = "model_timeout"
		}
		return v
	}

	v.Stage = "rules+model"
	v.Decision = Stricter(v.Decision, res.Decision)
	for _, cat := range res.Categories {
		if !slices.Contains(v.Categories, cat) {
			v.Categories = append(v.Categories, cat)
		}
	}
	slices.Sort(v.Categories)
	return v
}
