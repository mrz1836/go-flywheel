package brand

// howItWorks is the README's first picture: a job is committed with the data
// it belongs to, the wheel turns, and a worker finishes it.
func howItWorks(t Theme) string {
	c := newCanvas(1000, 330, "How go-flywheel works",
		"Your transaction commits an order and a job together. The flywheel picks the job up and hands it to a worker, "+
			"which finishes it on the first attempt. Every attempt is recorded.")

	const axis = 150 // the height the job travels at

	// Your transaction.
	c.rect(10, 30, 320, 224, 14, t.Card, t.Line)
	c.text(34, 68, 21, bold, t.Ink, start, "Your transaction")
	c.rect(34, 86, 272, 42, 8, t.Page, t.Line)
	c.text(50, 114, 19, mono, t.Ink, start, "order")
	c.text(290, 114, 19, mono, t.Muted, end, "#1042")
	c.rect(34, 136, 272, 42, 8, t.Page, t.Brand)
	c.text(50, 164, 19, mono, t.Brand, start, "job")
	c.text(290, 164, 19, mono, t.Ink, end, "send_receipt")
	c.addf(`<g class="commit">`)
	c.check(48, 216, 13, t.Good, t.Page)
	c.text(72, 223, 19, monoBold, t.Ink, start, "COMMIT")
	c.addf(`</g>`)

	// The path, the wheel, and the job on its rim.
	c.addf(`<path d="M330 %[1]dH392M608 %[1]dH670" stroke="%[2]s" stroke-width="3" stroke-linecap="round" stroke-dasharray="1 9" fill="none"/>`, axis, t.Muted)
	c.wheel(500, axis, 100, t.Brand, "turn")
	c.addf(`<g class="ride"><circle class="job" cx="400" cy="%d" r="14" fill="%s" stroke="%s" stroke-width="5"/></g>`, axis, t.Good, t.Page)

	// The worker.
	c.rect(670, 30, 320, 224, 14, t.Card, t.Line)
	c.text(694, 68, 21, bold, t.Ink, start, "Your worker")
	c.text(694, 114, 19, mono, t.Ink, start, "send_receipt")
	c.text(694, 146, 19, mono, t.Muted, start, "attempt 1")
	c.addf(`<g class="done">`)
	c.check(708, 216, 13, t.Good, t.Page)
	c.text(732, 223, 19, monoBold, t.Good, start, "succeeded")
	c.addf(`</g>`)

	for _, caption := range []struct {
		x    float64
		text string
	}{{170, "Saved together, or not at all"}, {500, "Turns until the work is done"}, {830, "Every attempt on record"}} {
		c.text(caption.x, 300, 19, regular, t.Muted, middle, caption.text)
	}

	// At rest the job sits on top of the rim. The rides rotate it about the
	// wheel's center; it moves outward from the rim at either end.
	c.addf(`<style>.ride{transform-origin:500px %dpx;transform:rotate(125deg)}</style>`, axis)
	c.animate(`.turn { transform-origin: 32px 32px; animation: turn 9s linear infinite; }
.ride { animation: ride 6s ease-in-out infinite; }
.job { animation: job 6s ease-in-out infinite; }
.commit { transform-origin: 48px 216px; animation: commit 6s ease-out infinite; }
.done { transform-origin: 708px 216px; animation: done 6s ease-out infinite; }
@keyframes turn { to { transform: rotate(360deg); } }
@keyframes ride { 0%, 22% { transform: rotate(0deg); } 68%, 100% { transform: rotate(180deg); } }
@keyframes job { 0%, 6% { transform: translateX(-70px); opacity: 0; } 10% { opacity: 1; } 22%, 68% { transform: none; opacity: 1; } 80% { opacity: 1; } 84%, 100% { transform: translateX(-70px); opacity: 0; } }
@keyframes commit { 0%, 12%, 100% { transform: none; } 5% { transform: scale(1.12); } }
@keyframes done { 0%, 100% { opacity: 1; transform: none; } 6%, 82% { opacity: 0.2; transform: none; } 86% { opacity: 1; transform: scale(1.12); } 94% { transform: none; } }
`)
	return c.String()
}

// crashRecovery is a timeline: a worker's process dies, the scheduler requeues
// the job once its lease has run out, and another worker finishes it.
func crashRecovery(t Theme) string {
	c := newCanvas(1000, 300, "How a crashed job is recovered",
		"Worker A runs a job and its process dies. The lease it held expires, the scheduler returns the job to "+
			"the queue, and worker B finishes it on the second attempt.")
	const (
		laneA, laneB = 84, 204
		bar          = 48
	)
	for _, lane := range []struct {
		y    float64
		name string
	}{{laneA, "Worker A"}, {laneB, "Worker B"}} {
		c.text(10, lane.y+7, 21, bold, t.Ink, start, lane.name)
		c.addf(`<path d="M130 %[1]sH990" stroke="%[2]s" stroke-width="2"/>`, num(lane.y), t.Line)
	}

	c.addf(`<g class="a">`)
	c.rect(130, laneA-bar/2, 290, bar, 10, t.Brand, "")
	c.addf(`</g><g class="at">`)
	c.text(150, laneA+7, 19, monoBold, t.Page, start, "attempt 1")
	c.addf(`</g><g class="crash"><circle cx="420" cy="%d" r="19" fill="%s"/>`, laneA, t.Bad)
	c.addf(`<path d="M412 %dl16 16m0-16l-16 16" stroke="%s" stroke-width="4" stroke-linecap="round"/>`, laneA-8, t.Page)
	c.text(420, laneA-38, 19, regular, t.Bad, middle, "the process dies")
	c.addf(`</g><g class="lease">`)
	c.addf(`<path d="M448 %[1]dH660V%[2]d" fill="none" stroke="%[3]s" stroke-width="3" stroke-dasharray="1 9" stroke-linecap="round" stroke-linejoin="round"/>`,
		laneA, laneB-bar/2-14, t.Muted)
	c.addf(`<path d="M652 %dl8 9l8-9" fill="none" stroke="%s" stroke-width="3" stroke-linecap="round" stroke-linejoin="round"/>`, laneB-bar/2-17, t.Muted)
	c.text(680, laneA+40, 19, regular, t.Muted, start, "its lease runs out, and the")
	c.text(680, laneA+64, 19, regular, t.Muted, start, "scheduler requeues the job")
	c.addf(`</g><g class="b">`)
	c.rect(640, laneB-bar/2, 330, bar, 10, t.Good, "")
	c.addf(`</g><g class="bt">`)
	c.text(660, laneB+7, 19, monoBold, t.Page, start, "attempt 2")
	c.addf(`</g><g class="ok">`)
	c.check(970, laneB, 19, t.Good, t.Page)
	c.addf(`<circle cx="970" cy="%d" r="21" fill="none" stroke="%s" stroke-width="4"/>`, laneB, t.Page)
	c.text(988, laneB+58, 19, regular, t.Good, end, "succeeded")
	c.addf(`</g>`)
	c.text(130, laneB+58, 19, regular, t.Muted, start, "Nothing to restart by hand.")

	c.animate(`.a { transform-origin: 130px 0; animation: a 9s linear infinite; }
.b { transform-origin: 640px 0; animation: b 9s linear infinite; }
.crash { animation: crash 9s linear infinite; }
.lease { animation: lease 9s linear infinite; }
.ok { animation: ok 9s linear infinite; }
.at { animation: at 9s linear infinite; }
.bt { animation: bt 9s linear infinite; }
@keyframes at { 0%, 10% { opacity: 0; } 13%, 100% { opacity: 1; } }
@keyframes bt { 0%, 55% { opacity: 0; } 58%, 100% { opacity: 1; } }
@keyframes a { 0% { transform: scaleX(0); } 24%, 100% { transform: none; } }
@keyframes crash { 0%, 24% { opacity: 0; } 26%, 100% { opacity: 1; } }
@keyframes lease { 0%, 32% { opacity: 0; } 38%, 100% { opacity: 1; } }
@keyframes b { 0%, 46% { transform: scaleX(0); } 70%, 100% { transform: none; } }
@keyframes ok { 0%, 70% { opacity: 0; } 72%, 100% { opacity: 1; } }
`)
	return c.String()
}
