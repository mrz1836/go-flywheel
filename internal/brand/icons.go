package brand

// An icon is a line drawing on a 48-unit grid. It uses cobalt, which stands
// out on both of GitHub's backgrounds, so one file serves both themes.
type icon struct {
	name, title string
	shapes      string
}

// svg is the icon's document.
func (i icon) svg() string {
	c := newCanvas(48, 48, i.title, "An icon.")
	c.addf(`<g fill="none" stroke="%s" stroke-width="3.5" stroke-linecap="round" stroke-linejoin="round">%s</g>`, Cobalt, i.shapes)
	return c.String()
}

// icons are the README's feature icons.
func icons() []icon {
	return []icon{
		{"transaction", "Transactional enqueue", `<path d="M8 13c0-4 7-7 16-7s16 3 16 7-7 7-16 7S8 17 8 13zM8 13v22c0 4 7 7 16 7M40 13v9"/><path d="M29 36l5 5 9-10"/>`},
		{"retry", "Retries and timeouts", `<path d="M40 24a16 16 0 1 1-5-11.6M36 5v8h-8"/><path d="M24 15v9l6 4"/>`},
		{"recovery", "Crash recovery", `<path d="M24 5l16 6v12c0 10-7 16-16 20C15 39 8 33 8 23V11z"/><path d="M14 25h5l3-7 5 12 3-5h4"/>`},
		{"schedule", "Schedules", `<rect x="7" y="9" width="34" height="32" rx="5"/><path d="M7 19h34M16 5v8M32 5v8"/><path d="M16 27h.01M24 27h.01M32 27h.01M16 34h.01M24 34h.01"/>`},
		{"unique", "Unique jobs", `<circle cx="16" cy="24" r="10"/><path d="M26 24h17v7M35 24v5"/>`},
		{"limits", "Rate and concurrency limits", `<path d="M9 37a18 18 0 1 1 30 0"/><path d="M24 28l8-10"/><circle cx="24" cy="29" r="2.5"/>`},
		{"batches", "Batches and barriers", `<circle cx="9" cy="10" r="4"/><circle cx="9" cy="24" r="4"/><circle cx="9" cy="38" r="4"/><path d="M14 10h5c5 0 5 14 10 14M14 24h15M14 38h5c5 0 5-14 10-14"/><circle cx="36" cy="24" r="6"/>`},
		{"controls", "Job controls", `<path d="M7 13h14M31 13h10M7 35h8M25 35h16"/><circle cx="26" cy="13" r="5"/><circle cx="20" cy="35" r="5"/><path d="M7 24h22M39 24h2"/><circle cx="34" cy="24" r="5"/>`},
		{"observe", "Metrics and tracing", `<path d="M7 6v35h35"/><path d="M14 31l8-10 7 6 11-15"/>`},
	}
}
