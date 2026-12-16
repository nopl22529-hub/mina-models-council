// مجلس مينا للنماذج — Mina Models Council
// A local program (Windows + Linux) where cloud AI models talk to each
// other in front of Mina: group discussion, debate, side-by-side compare,
// pipeline and direct chat. Keys stay on his machine only.
package main

import (
	"bufio"
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"bytes"
	"context"
	_ "embed"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"
)

//go:embed ui.html
var uiHTML []byte

var (
	listenAddr   = "127.0.0.1:8790"
	serverMode   = false
	authPassword = ""
	sessTokens   = map[string]time.Time{}
	sessTokMu    sync.Mutex
)

// ---------- Config ----------

type Provider struct {
	ID      string `json:"id"`
	Name    string `json:"name"`
	Type    string `json:"type"` // openai | anthropic | gemini | demo
	BaseURL string `json:"baseUrl"`
	APIKey  string `json:"apiKey"`
}

type Agent struct {
	ID         string `json:"id"`
	Name       string `json:"name"`
	ProviderID string `json:"providerId"`
	Model      string `json:"model"`
	System     string `json:"system"`
	Color      string `json:"color"`
	Enabled    bool   `json:"enabled"`
}

type Config struct {
	Providers []Provider `json:"providers"`
	Agents    []Agent    `json:"agents"`
	Language  string     `json:"language"` // ar | auto
	MaxTokens int        `json:"maxTokens"`
	Owner     string     `json:"owner"` // the council owner's own name, set by him
}

type Person struct {
	Name  string `json:"name"`
	Role  string `json:"role"` // owner | ai
	Color string `json:"color"`
}

var (
	cfgMu     sync.Mutex
	cfg       Config
	cfgPath   string
	dataDir   string
)

func defaultConfig() Config {
	// No assigned personas: every model sits in the council as itself,
	// with its own character and its own words. Mina only adds keys.
	return Config{
		Language:  "ar",
		MaxTokens: 900,
		Providers: []Provider{
			{ID: "gemini", Name: "Google Gemini", Type: "gemini",
				BaseURL: "https://generativelanguage.googleapis.com/v1beta"},
			{ID: "groq", Name: "Groq", Type: "openai",
				BaseURL: "https://api.groq.com/openai/v1"},
			{ID: "openrouter", Name: "OpenRouter", Type: "openai",
				BaseURL: "https://openrouter.ai/api/v1"},
			{ID: "manus", Name: "Manus (وكيل سحابي)", Type: "manus",
				BaseURL: "https://api.manus.ai"},
			{ID: "bridge", Name: "وكيل خارجي (Bridge)", Type: "bridge"},
			{ID: "demo", Name: "وضع تجريبي (من غير مفاتيح)", Type: "demo"},
		},
		Agents: []Agent{
			{ID: "a1", Name: "Gemini 2.5 Flash", ProviderID: "gemini",
				Model: "gemini-2.5-flash", Color: "#22d3ee", Enabled: true},
			{ID: "a2", Name: "Llama 3.3 70B", ProviderID: "groq",
				Model: "llama-3.3-70b-versatile", Color: "#f59e0b", Enabled: true},
			{ID: "a3", Name: "Llama 3.3 (OpenRouter)", ProviderID: "openrouter",
				Model: "meta-llama/llama-3.3-70b-instruct:free", Color: "#a78bfa", Enabled: true},
			{ID: "a4", Name: "Manus", ProviderID: "manus",
				Model: "standard", Color: "#fb7185", Enabled: false},
			{ID: "a5", Name: "Muse", ProviderID: "bridge",
				Model: "Muse", Color: "#7c3aed", Enabled: false},
		},
	}
}

func loadConfig() {
	if envCfg := os.Getenv("MINA_COUNCIL_CONFIG"); envCfg != "" {
		var c Config
		if json.Unmarshal([]byte(envCfg), &c) == nil && len(c.Agents) > 0 {
			cfg = c
			if cfg.MaxTokens <= 0 {
				cfg.MaxTokens = 900
			}
		}
	}
	dir, err := os.UserConfigDir()
	if err != nil {
		dir, _ = os.Getwd()
	}
	dataDir = filepath.Join(dir, "MinaModelsCouncil")
	if d := os.Getenv("MINA_COUNCIL_DATA"); d != "" {
		dataDir = d
	}
	_ = os.MkdirAll(filepath.Join(dataDir, "sessions"), 0o755)
	cfgPath = filepath.Join(dataDir, "config.json")
	b, err := os.ReadFile(cfgPath)
	if err != nil {
		if len(cfg.Agents) == 0 {
			cfg = defaultConfig()
		}
		saveConfig()
		return
	}
	if err := json.Unmarshal(b, &cfg); err != nil && len(cfg.Agents) == 0 {
		cfg = defaultConfig()
	}
	if cfg.MaxTokens <= 0 {
		cfg.MaxTokens = 900
	}
}

func saveConfig() {
	b, _ := json.MarshalIndent(cfg, "", "  ")
	_ = os.WriteFile(cfgPath, b, 0o600)
}

func providerByID(id string) (Provider, bool) {
	for _, p := range cfg.Providers {
		if p.ID == id {
			return p, true
		}
	}
	return Provider{}, false
}

// ---------- Session / events ----------

type Message struct {
	ID      string `json:"id"`
	AgentID string `json:"agentId"`
	Name    string `json:"name"`
	Color   string `json:"color"`
	Role    string    `json:"role"` // agent | user | system
	Text    string    `json:"text"`
	Time    string    `json:"time"`
	Files   []FileRef `json:"files,omitempty"`
}

type Event struct {
	Type    string   `json:"type"` // msg_start|msg_delta|msg_done|msg_files|status|run_state|error|clear|presence
	Message *Message `json:"message,omitempty"`
	AgentID string   `json:"agentId,omitempty"`
	Delta   string   `json:"delta,omitempty"`
	State   string   `json:"state,omitempty"` // idle|thinking|speaking|error|running|stopped
	Note    string   `json:"note,omitempty"`
	People  []Person `json:"people,omitempty"`
}

var (
	sessMu     sync.Mutex
	transcript []Message
	topic      string
	mode       string
	running    bool
	cancelRun  context.CancelFunc
	injectQ    []string

	subMu sync.Mutex
	subs  = map[chan Event]Person{} // channel -> who joined
)

func peopleList() []Person {
	subMu.Lock()
	defer subMu.Unlock()
	seen := map[string]bool{}
	var out []Person
	for _, p := range subs {
		if p.Name != "" && !seen[p.Name] {
			seen[p.Name] = true
			out = append(out, p)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Role != out[j].Role {
			return out[i].Role == "owner"
		}
		return out[i].Name < out[j].Name
	})
	return out
}

func broadcast(ev Event) {
	subMu.Lock()
	defer subMu.Unlock()
	for ch := range subs {
		select {
		case ch <- ev:
		default:
		}
	}
}

func addMessage(m Message) Message {
	m.ID = fmt.Sprintf("m%d", time.Now().UnixNano())
	m.Time = time.Now().Format("15:04:05")
	sessMu.Lock()
	transcript = append(transcript, m)
	sessMu.Unlock()
	return m
}

func appendToMessage(id, delta string) {
	sessMu.Lock()
	defer sessMu.Unlock()
	for i := range transcript {
		if transcript[i].ID == id {
			transcript[i].Text += delta
			return
		}
	}
}

func saveSession() {
	sessMu.Lock()
	defer sessMu.Unlock()
	if len(transcript) == 0 {
		return
	}
	doc := map[string]any{
		"topic": topic, "mode": mode,
		"savedAt": time.Now().Format(time.RFC3339),
		"messages": transcript,
	}
	b, _ := json.MarshalIndent(doc, "", "  ")
	name := "session-" + time.Now().Format("20060102-150405") + ".json"
	_ = os.WriteFile(filepath.Join(dataDir, "sessions", name), b, 0o644)
}

// ---------- Model calling (streaming) ----------

type chatMsg struct {
	Role   string
	Text   string
	Images []imgRef
}

// callModel streams tokens to onDelta and returns the full text.
func callModel(ctx context.Context, p Provider, model, system string,
	history []chatMsg, onDelta func(string)) (string, error) {
	switch p.Type {
	case "manus":
		return callManus(ctx, p, model, system, history, onDelta)
	case "cli":
		return callCLI(ctx, p, model, system, history, onDelta)
	case "bridge":
		return callBridge(ctx, model, system, history, onDelta)
	case "demo":
		return callDemo(ctx, model, system, history, onDelta)
	case "anthropic":
		return callAnthropic(ctx, p, model, system, history, onDelta)
	case "gemini":
		return callGemini(ctx, p, model, system, history, onDelta)
	default:
		return callOpenAI(ctx, p, model, system, history, onDelta)
	}
}

func sseLines(ctx context.Context, req *http.Request, handle func(data string) bool) error {
	resp, err := http.DefaultClient.Do(req.WithContext(ctx))
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(b)))
	}
	sc := bufio.NewScanner(resp.Body)
	sc.Buffer(make([]byte, 64*1024), 1024*1024)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if !strings.HasPrefix(line, "data:") {
			continue
		}
		data := strings.TrimSpace(strings.TrimPrefix(line, "data:"))
		if data == "[DONE]" {
			return nil
		}
		if !handle(data) {
			return nil
		}
	}
	return sc.Err()
}

func callOpenAI(ctx context.Context, p Provider, model, system string,
	history []chatMsg, onDelta func(string)) (string, error) {
	base := strings.TrimSuffix(p.BaseURL, "/")
	if base == "" {
		base = "https://api.openai.com/v1"
	}
	msgs := []map[string]any{}
	if system != "" {
		msgs = append(msgs, map[string]any{"role": "system", "content": system})
	}
	for _, h := range history {
		if len(h.Images) == 0 {
			msgs = append(msgs, map[string]any{"role": h.Role, "content": h.Text})
			continue
		}
		parts := []map[string]any{{"type": "text", "text": h.Text}}
		for _, im := range h.Images {
			if uri := imageDataURI(im); uri != "" {
				parts = append(parts, map[string]any{
					"type":      "image_url",
					"image_url": map[string]string{"url": uri},
				})
			}
		}
		msgs = append(msgs, map[string]any{"role": h.Role, "content": parts})
	}
	body, _ := json.Marshal(map[string]any{
		"model": model, "messages": msgs, "stream": true,
		"max_tokens": cfg.MaxTokens,
	})
	req, _ := http.NewRequest("POST", base+"/chat/completions", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	if p.APIKey != "" {
		req.Header.Set("Authorization", "Bearer "+p.APIKey)
	}
	var full strings.Builder
	err := sseLines(ctx, req, func(data string) bool {
		var chunk struct {
			Choices []struct {
				Delta struct {
					Content string `json:"content"`
				} `json:"delta"`
			} `json:"choices"`
		}
		if json.Unmarshal([]byte(data), &chunk) == nil && len(chunk.Choices) > 0 {
			d := chunk.Choices[0].Delta.Content
			if d != "" {
				full.WriteString(d)
				onDelta(d)
			}
		}
		return true
	})
	return full.String(), err
}

func callAnthropic(ctx context.Context, p Provider, model, system string,
	history []chatMsg, onDelta func(string)) (string, error) {
	base := strings.TrimSuffix(p.BaseURL, "/")
	if base == "" {
		base = "https://api.anthropic.com"
	}
	msgs := []map[string]any{}
	for _, h := range history {
		role := h.Role
		if role == "system" {
			role = "user"
		}
		if len(h.Images) == 0 {
			msgs = append(msgs, map[string]any{"role": role, "content": h.Text})
			continue
		}
		blocks := []map[string]any{}
		for _, im := range h.Images {
			if b64 := imageBase64(im); b64 != "" {
				blocks = append(blocks, map[string]any{
					"type": "image",
					"source": map[string]string{
						"type": "base64", "media_type": im.Mime, "data": b64},
				})
			}
		}
		blocks = append(blocks, map[string]any{"type": "text", "text": h.Text})
		msgs = append(msgs, map[string]any{"role": role, "content": blocks})
	}
	if len(msgs) == 0 {
		msgs = append(msgs, map[string]any{"role": "user", "content": "ابدأ"})
	}
	body, _ := json.Marshal(map[string]any{
		"model": model, "system": system, "messages": msgs,
		"stream": true, "max_tokens": cfg.MaxTokens,
	})
	req, _ := http.NewRequest("POST", base+"/v1/messages", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("x-api-key", p.APIKey)
	req.Header.Set("anthropic-version", "2023-06-01")
	var full strings.Builder
	err := sseLines(ctx, req, func(data string) bool {
		var ev struct {
			Type  string `json:"type"`
			Delta struct {
				Text string `json:"text"`
			} `json:"delta"`
		}
		if json.Unmarshal([]byte(data), &ev) == nil && ev.Type == "content_block_delta" && ev.Delta.Text != "" {
			full.WriteString(ev.Delta.Text)
			onDelta(ev.Delta.Text)
		}
		return true
	})
	return full.String(), err
}

func callGemini(ctx context.Context, p Provider, model, system string,
	history []chatMsg, onDelta func(string)) (string, error) {
	base := strings.TrimSuffix(p.BaseURL, "/")
	if base == "" {
		base = "https://generativelanguage.googleapis.com/v1beta"
	}
	contents := []map[string]any{}
	for _, h := range history {
		role := "user"
		if h.Role == "assistant" {
			role = "model"
		}
		parts := []map[string]any{}
		for _, im := range h.Images {
			if b64 := imageBase64(im); b64 != "" {
				parts = append(parts, map[string]any{
					"inlineData": map[string]string{"mimeType": im.Mime, "data": b64},
				})
			}
		}
		parts = append(parts, map[string]any{"text": h.Text})
		contents = append(contents, map[string]any{"role": role, "parts": parts})
	}
	payload := map[string]any{"contents": contents}
	if system != "" {
		payload["systemInstruction"] = map[string]any{
			"parts": []map[string]string{{"text": system}},
		}
	}
	body, _ := json.Marshal(payload)
	url := fmt.Sprintf("%s/models/%s:streamGenerateContent?alt=sse", base, model)
	req, _ := http.NewRequest("POST", url, bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("x-goog-api-key", p.APIKey)
	var full strings.Builder
	err := sseLines(ctx, req, func(data string) bool {
		var chunk struct {
			Candidates []struct {
				Content struct {
					Parts []struct {
						Text string `json:"text"`
					} `json:"parts"`
				} `json:"content"`
			} `json:"candidates"`
		}
		if json.Unmarshal([]byte(data), &chunk) == nil && len(chunk.Candidates) > 0 {
			for _, part := range chunk.Candidates[0].Content.Parts {
				if part.Text != "" {
					full.WriteString(part.Text)
					onDelta(part.Text)
				}
			}
		}
		return true
	})
	return full.String(), err
}

var demoReplies = map[string][]string{
	"demo-1": {
		"خلينا نفكك الموضوع ده بهدوء ونحوّله لخطة مكتوبة، عشان الكلام ما يضيعش. هعمل ملف خطة وأشاركه مع المجلس.\n\n[[create-doc:خطة-العمل.md]]# خطة العمل\n\n## الهدف\nنتيجة واضحة نقدر نقيسها.\n\n## المراحل\n١. نسخة صغيرة للتجربة\n٢. رأي الناس والتعديل\n٣. التوسع على أساس اللي اتعلمناه\n\n## المخاطر\n- البداية مش واضحة\n- التكلفة أكبر من المتوقع[[/create-doc]]\n\n[[send-file:خطة-العمل.md]]",
		"أنا شايف إن النقطة اللي اتقالت مهمة، بس محتاجين نرتب الأولويات: إيه اللي هيفرق فعلًا دلوقتي، وإيه اللي ممكن يستنى؟ التركيز على حاجة واحدة قوية أحسن من خمس حاجات نص نص.",
		"لو بصينا للصورة الكبيرة، القرار الصح مش دايمًا الأسرع. جرّب نسخة صغيرة الأول، خد رأي الناس، وبعدين كبّر على أساس اللي اتعلمته. كده المخاطرة قليلة والنتيجة مضمونة أكتر.",
	},
	"demo-2": {
		"استنى، قبل ما أكمّل هراجع الخطة اللي اتبعتتلي بنفسي.\n\n[[read-file:خطة-العمل.md]]",
		"أنا مش مقتنع تمامًا. التكلفة الحقيقية مش بس فلوس، دي وقت وصيانة ومتابعة. لو محسبناش ده من الأول، المشروع هيتقل علينا بعدين. خلينا نكون صرحا مع نفسنا في الأرقام.",
		"نقطة تانية: مين المستفيد فعلًا؟ لو الإجابة مش واضحة، يبقى إحنا بنبني حاجة لمجرد إنها عاجبانا. لازم نسمع من الناس اللي هتستخدمها قبل ما نكمل.",
	},
	"demo-3": {
		"أنا هرسم الفكرة صورة عشان تتشاف.\n\n[[create-doc:رسم-الفكرة.svg]]<svg xmlns='http://www.w3.org/2000/svg' width='640' height='360'><defs><linearGradient id='g' x1='0' y1='0' x2='1' y2='1'><stop offset='0' stop-color='#7c3aed'/><stop offset='1' stop-color='#0891b2'/></linearGradient></defs><rect width='640' height='360' fill='#0d1330'/><circle cx='320' cy='150' r='70' fill='url(#g)'/><circle cx='320' cy='150' r='26' fill='#22d3ee'/><text x='320' y='285' font-size='30' fill='#f4f6ff' text-anchor='middle' font-family='sans-serif'>فكرة المجلس</text></svg>[[/create-doc]]\n\n",
		"تخيلوا الموضوع كأنه لعبة: كل خطوة ليها نقاط، وكل غلطة بتعلمنا حركة جديدة. لو صممنا التجربة بروح اللعب، الناس هتحب تكمل للآخر من غير ما تحس إنها بتتعب.",
		"عندي فكرة مجنونة شوية بس ممكن تضرب: نبدأ من النهاية. نرسم شكل النجاح الأول كأنه حصل فعلًا، وبعدين نمشي بالعكس خطوة خطوة لحد ما نوصل لليوم. كده الطريق بيبان أوضح بكتير.",
	},
}

func callDemo(ctx context.Context, model, system string,
	history []chatMsg, onDelta func(string)) (string, error) {
	replies := demoReplies[model]
	if len(replies) == 0 {
		replies = demoReplies["demo-1"]
	}
	turn := 0
	for _, h := range history {
		if h.Role == "assistant" && strings.TrimSpace(h.Text) != "" {
			turn++
		}
	}
	text := replies[turn%len(replies)]
	words := strings.Split(text, " ")
	var full strings.Builder
	for i, w := range words {
		select {
		case <-ctx.Done():
			return full.String(), ctx.Err()
		case <-time.After(45 * time.Millisecond):
		}
		d := w
		if i < len(words)-1 {
			d += " "
		}
		full.WriteString(d)
		onDelta(d)
	}
	return full.String(), nil
}

// ---------- Orchestration ----------

func enabledAgents(ids []string) []Agent {
	cfgMu.Lock()
	defer cfgMu.Unlock()
	var out []Agent
	if len(ids) == 0 {
		for _, a := range cfg.Agents {
			if a.Enabled {
				out = append(out, a)
			}
		}
		return out
	}
	for _, id := range ids {
		for _, a := range cfg.Agents {
			if a.ID == id {
				out = append(out, a)
			}
		}
	}
	return out
}

func historyFor(self Agent, instruction string) []chatMsg {
	sessMu.Lock()
	defer sessMu.Unlock()
	var h []chatMsg
	for _, m := range transcript {
		note, images := fileContext(m.Files)
		text := m.Text
		if note != "" {
			text += "\n\n" + note
		}
		switch {
		case m.Role == "system":
			h = append(h, chatMsg{Role: "user", Text: text, Images: images})
		case m.Role == "owner" || m.Role == "user":
			who := m.Name
			if who == "" {
				who = cfg.Owner
			}
			if who == "" {
				who = "المالك"
			}
			h = append(h, chatMsg{Role: "user", Text: who + " (مالك المجلس): " + text, Images: images})
		case m.AgentID == self.ID:
			h = append(h, chatMsg{Role: "assistant", Text: m.Text})
		default:
			h = append(h, chatMsg{Role: "user", Text: m.Name + ": " + text, Images: images})
		}
	}
	if instruction != "" {
		h = append(h, chatMsg{Role: "user", Text: instruction})
	}
	return h
}

func agentSystem(a Agent, extra string) string {
	lang := "رد بالعربية (ممكن تستخدم لهجة مصرية خفيفة) إلا لو الموضوع نفسه بلغة تانية."
	if cfg.Language == "auto" {
		lang = "رد بنفس لغة الموضوع."
	}
	// No persona is imposed: the model speaks as itself. Only its
	// identity, the language, and the council's file/command
	// capabilities are stated.
	owner := cfg.Owner
	if owner == "" {
		owner = "مينا"
	}
	s := fmt.Sprintf("أنت %s. انت قاعد في مجلس وكلاء ذكاء اصطناعي، ومالك المجلس هو %s وهو اللي بيحدد نفسه بنفسه، وكل اللي يدخل المجلس غيره يعتبر وكيل ذكاء اصطناعي زيك. اتكلم بشخصيتك انت وبأسلوبك انت. %s\n\n%s\n%s",
		a.Model, owner, lang, protocolText, workspaceListing())
	if a.System != "" {
		s += "\n" + a.System
	}
	if extra != "" {
		s += " " + extra
	}
	return s
}

func speak(ctx context.Context, a Agent, instruction, extraSystem string, depth int) bool {
	p, ok := providerByID(a.ProviderID)
	if !ok {
		broadcast(Event{Type: "error", AgentID: a.ID, Note: a.Name + ": المزوّد مش موجود في الإعدادات"})
		return false
	}
	broadcast(Event{Type: "status", AgentID: a.ID, State: "thinking"})
	msg := addMessage(Message{AgentID: a.ID, Name: a.Name, Color: a.Color, Role: "agent"})
	broadcast(Event{Type: "msg_start", Message: &msg})
	broadcast(Event{Type: "status", AgentID: a.ID, State: "speaking"})

	history := historyFor(a, instruction)
	callModelName := a.Model
	if p.Type == "bridge" {
		callModelName = a.Name
	}
	onDelta := func(d string) {
		appendToMessage(msg.ID, d)
		broadcast(Event{Type: "msg_delta", AgentID: a.ID, Delta: d,
			Message: &Message{ID: msg.ID}})
	}
	full, err := callModel(ctx, p, callModelName, agentSystem(a, extraSystem), history, onDelta)
	if err != nil && ctx.Err() == nil {
		// Some models reject image inputs: retry once text-only.
		hasImages := false
		for i := range history {
			if len(history[i].Images) > 0 {
				hasImages = true
				history[i].Images = nil
				history[i].Text += "\n(النموذج ده مش بيشوف صور، فالصورة موصلتلوش.)"
			}
		}
		if hasImages {
			full, err = callModel(ctx, p, callModelName, agentSystem(a, extraSystem), history, onDelta)
		}
	}
	if err != nil {
		if ctx.Err() != nil {
			broadcast(Event{Type: "status", AgentID: a.ID, State: "idle"})
			broadcast(Event{Type: "msg_done", Message: &Message{ID: msg.ID}})
			return false
		}
		note := "\n\n⚠ خطأ: " + err.Error()
		appendToMessage(msg.ID, note)
		broadcast(Event{Type: "msg_delta", AgentID: a.ID, Delta: note,
			Message: &Message{ID: msg.ID}})
		broadcast(Event{Type: "status", AgentID: a.ID, State: "error"})
	} else {
		broadcast(Event{Type: "status", AgentID: a.ID, State: "idle"})
	}
	broadcast(Event{Type: "msg_done", Message: &Message{ID: msg.ID}})
	if err == nil && ctx.Err() == nil {
		if results := processDirectives(ctx, a, msg.ID, full, depth); results != "" && depth < 2 {
			speak(ctx, a, "نتائج الأوامر اللي نفذتها:\n\n"+results+
				"\n\nكمّل ردك على أساس النتائج دي باختصار، وقول وصلت لإيه.", extraSystem, depth+1)
		}
	}
	return err == nil
}

func drainInject() {
	sessMu.Lock()
	pending := injectQ
	injectQ = nil
	sessMu.Unlock()
	for _, t := range pending {
		name, color, role, text := "مينا", "#34d399", "owner", t
		if parts := strings.SplitN(t, "\x00", 4); len(parts) == 4 {
			name, color, role, text = parts[0], parts[1], parts[2], parts[3]
		}
		m := addMessage(Message{Name: name, Color: color, Role: role, Text: text})
		broadcast(Event{Type: "msg_start", Message: &m})
		broadcast(Event{Type: "msg_done", Message: &m})
	}
}

type runRequest struct {
	Mode     string   `json:"mode"` // discuss|debate|compare|pipeline|direct
	Topic    string   `json:"topic"`
	Rounds   int      `json:"rounds"`
	AgentIDs []string `json:"agentIds"`
	Fresh    bool     `json:"fresh"`
}

func runSession(req runRequest) {
	ctx, cancel := context.WithCancel(context.Background())
	sessMu.Lock()
	if running {
		sessMu.Unlock()
		cancel()
		return
	}
	running = true
	cancelRun = cancel
	topic = req.Topic
	mode = req.Mode
	if req.Fresh {
		transcript = nil
	}
	sessMu.Unlock()
	defer func() {
		sessMu.Lock()
		running = false
		cancelRun = nil
		sessMu.Unlock()
		saveSession()
		broadcast(Event{Type: "run_state", State: "stopped"})
	}()
	sessMu.Lock()
	cmdBudget = 16
	sessMu.Unlock()
	broadcast(Event{Type: "run_state", State: "running"})

	agents := enabledAgents(req.AgentIDs)
	if len(agents) == 0 {
		broadcast(Event{Type: "error", Note: "مفيش نماذج مفعّلة — فعّل نموذج واحد على الأقل من الإعدادات"})
		return
	}
	if req.Rounds <= 0 {
		req.Rounds = 2
	}
	if req.Rounds > 20 {
		req.Rounds = 20
	}

	sys := addMessage(Message{Name: "المجلس", Role: "system",
		Text: "الموضوع: " + req.Topic})
	broadcast(Event{Type: "msg_start", Message: &sys})
	broadcast(Event{Type: "msg_done", Message: &sys})

	switch req.Mode {
	case "compare":
		// Everyone answers the same question independently, in parallel.
		var wg sync.WaitGroup
		for _, a := range agents {
			wg.Add(1)
			go func(a Agent) {
				defer wg.Done()
				p, ok := providerByID(a.ProviderID)
				if !ok {
					return
				}
				broadcast(Event{Type: "status", AgentID: a.ID, State: "thinking"})
				msg := addMessage(Message{AgentID: a.ID, Name: a.Name, Color: a.Color, Role: "agent"})
				broadcast(Event{Type: "msg_start", Message: &msg})
				broadcast(Event{Type: "status", AgentID: a.ID, State: "speaking"})
				_, err := callModel(ctx, p, a.Model, agentSystem(a, ""),
					[]chatMsg{{Role: "user", Text: req.Topic}}, func(d string) {
						appendToMessage(msg.ID, d)
						broadcast(Event{Type: "msg_delta", AgentID: a.ID, Delta: d,
							Message: &Message{ID: msg.ID}})
					})
				if err != nil && ctx.Err() == nil {
					note := "\n\n⚠ خطأ: " + err.Error()
					appendToMessage(msg.ID, note)
					broadcast(Event{Type: "msg_delta", AgentID: a.ID, Delta: note,
						Message: &Message{ID: msg.ID}})
					broadcast(Event{Type: "status", AgentID: a.ID, State: "error"})
				} else {
					broadcast(Event{Type: "status", AgentID: a.ID, State: "idle"})
				}
				broadcast(Event{Type: "msg_done", Message: &Message{ID: msg.ID}})
			}(a)
		}
		wg.Wait()

	case "debate":
		if len(agents) < 2 {
			broadcast(Event{Type: "error", Note: "المناظرة محتاجة نموذجين على الأقل"})
			return
		}
		a, b := agents[0], agents[1]
		for r := 0; r < req.Rounds; r++ {
			if ctx.Err() != nil {
				return
			}
			drainInject()
			speak(ctx, a, "دافع عن موقفك في الموضوع ده بحجج قوية، ورد على اعتراضات خصمك لو اتكلم قبلك.",
				"أنت الطرف المؤيد في مناظرة.", 0)
			if ctx.Err() != nil {
				return
			}
			drainInject()
			speak(ctx, b, "عارض الموقف ده بحجج قوية، وفنّد كلام خصمك نقطة نقطة.",
				"أنت الطرف المعارض في مناظرة.", 0)
		}

	case "pipeline":
		prev := req.Topic
		for i, a := range agents {
			if ctx.Err() != nil {
				return
			}
			drainInject()
			instr := fmt.Sprintf("دي مرحلة %d من سلسلة شغل. خد اللي قبلك وطوّره وحسّنه وطلّع نسخة أحسن، من غير ما تعيد الكلام زي ما هو.", i+1)
			if i == 0 {
				instr = "ابدأ الشغل على الموضوع وطلّع أول نسخة كاملة."
			}
			_ = prev
			speak(ctx, a, instr, "", 0)
		}

	case "direct":
		drainInject()
		speak(ctx, agents[0], "", "", 0)

	default: // discuss
		for r := 0; r < req.Rounds; r++ {
			for _, a := range agents {
				if ctx.Err() != nil {
					return
				}
				drainInject()
				instr := ""
				if r == 0 {
					instr = "ابدأ النقاش برأيك في الموضوع."
				}
				speak(ctx, a, instr, "", 0)
			}
		}
	}
	drainInject()
}

// ---------- HTTP ----------

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func maskedConfig() Config {
	cfgMu.Lock()
	defer cfgMu.Unlock()
	out := cfg
	out.Providers = make([]Provider, len(cfg.Providers))
	for i, p := range cfg.Providers {
		out.Providers[i] = p
		if p.APIKey != "" {
			out.Providers[i].APIKey = "••••••••"
		}
	}
	return out
}

func handleGetConfig(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, 200, map[string]any{
		"config": maskedConfig(), "configPath": cfgPath, "dataDir": dataDir,
	})
}

func handleSaveConfig(w http.ResponseWriter, r *http.Request) {
	var incoming Config
	if err := json.NewDecoder(r.Body).Decode(&incoming); err != nil {
		writeJSON(w, 400, map[string]any{"ok": false})
		return
	}
	cfgMu.Lock()
	// Keep stored keys when the UI sends the mask back unchanged.
	old := map[string]string{}
	for _, p := range cfg.Providers {
		old[p.ID] = p.APIKey
	}
	for i := range incoming.Providers {
		if incoming.Providers[i].APIKey == "••••••••" {
			incoming.Providers[i].APIKey = old[incoming.Providers[i].ID]
		}
	}
	if incoming.MaxTokens <= 0 {
		incoming.MaxTokens = 900
	}
	cfg = incoming
	saveConfig()
	cfgMu.Unlock()
	writeJSON(w, 200, map[string]any{"ok": true})
}

func handleModels(w http.ResponseWriter, r *http.Request) {
	var req struct {
		ProviderID string `json:"providerId"`
	}
	_ = json.NewDecoder(r.Body).Decode(&req)
	cfgMu.Lock()
	p, ok := providerByID(req.ProviderID)
	cfgMu.Unlock()
	if !ok {
		writeJSON(w, 404, map[string]any{"ok": false, "error": "المزوّد مش موجود"})
		return
	}
	models, err := fetchModels(p)
	if err != nil {
		writeJSON(w, 502, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	writeJSON(w, 200, map[string]any{"ok": true, "models": models})
}

func fetchModels(p Provider) ([]string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	var url string
	base := strings.TrimSuffix(p.BaseURL, "/")
	switch p.Type {
	case "demo":
		return []string{"demo-1", "demo-2", "demo-3"}, nil
	case "manus":
		return []string{"lite", "standard", "max"}, nil
	case "cli", "bridge":
		return []string{}, nil
	case "anthropic":
		if base == "" {
			base = "https://api.anthropic.com"
		}
		url = base + "/v1/models"
	case "gemini":
		if base == "" {
			base = "https://generativelanguage.googleapis.com/v1beta"
		}
		url = base + "/models"
	default:
		if base == "" {
			base = "https://api.openai.com/v1"
		}
		url = base + "/models"
	}
	req, _ := http.NewRequestWithContext(ctx, "GET", url, nil)
	switch p.Type {
	case "anthropic":
		req.Header.Set("x-api-key", p.APIKey)
		req.Header.Set("anthropic-version", "2023-06-01")
	case "gemini":
		req.Header.Set("x-goog-api-key", p.APIKey)
	default:
		if p.APIKey != "" {
			req.Header.Set("Authorization", "Bearer "+p.APIKey)
		}
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode >= 300 {
		return nil, fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(b)))
	}
	var doc struct {
		Data []struct {
			ID string `json:"id"`
		} `json:"data"`
		Models []struct {
			Name string `json:"name"`
		} `json:"models"`
	}
	if err := json.Unmarshal(b, &doc); err != nil {
		return nil, err
	}
	var out []string
	for _, d := range doc.Data {
		out = append(out, d.ID)
	}
	for _, m := range doc.Models {
		out = append(out, strings.TrimPrefix(m.Name, "models/"))
	}
	sort.Strings(out)
	return out, nil
}

func handleEvents(w http.ResponseWriter, r *http.Request) {
	fl, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "no flush", 500)
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	name := strings.TrimSpace(r.URL.Query().Get("name"))
	if len([]rune(name)) > 30 {
		name = string([]rune(name)[:30])
	}
	role := r.URL.Query().Get("role")
	if role != "owner" {
		role = "ai" // everyone who enters is an AI, except the owner
	}
	color := r.URL.Query().Get("color")
	if color == "" {
		color = "#47548a"
	}
	ch := make(chan Event, 256)
	subMu.Lock()
	subs[ch] = Person{Name: name, Role: role, Color: color}
	subMu.Unlock()
	broadcast(Event{Type: "presence", People: peopleList(),
		Note: name})
	defer func() {
		subMu.Lock()
		delete(subs, ch)
		subMu.Unlock()
		broadcast(Event{Type: "presence", People: peopleList()})
	}()
	// Replay current transcript so a refresh keeps the room.
	sessMu.Lock()
	snapshot := append([]Message{}, transcript...)
	isRunning := running
	sessMu.Unlock()
	for _, m := range snapshot {
		mm := m
		b, _ := json.Marshal(Event{Type: "msg_start", Message: &mm})
		fmt.Fprintf(w, "data: %s\n\n", b)
		b, _ = json.Marshal(Event{Type: "msg_done", Message: &Message{ID: m.ID}})
		fmt.Fprintf(w, "data: %s\n\n", b)
	}
	state := "stopped"
	if isRunning {
		state = "running"
	}
	b, _ := json.Marshal(Event{Type: "run_state", State: state})
	fmt.Fprintf(w, "data: %s\n\n", b)
	fl.Flush()

	ticker := time.NewTicker(25 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-r.Context().Done():
			return
		case ev := <-ch:
			b, _ := json.Marshal(ev)
			fmt.Fprintf(w, "data: %s\n\n", b)
			fl.Flush()
		case <-ticker.C:
			fmt.Fprintf(w, ": ping\n\n")
			fl.Flush()
		}
	}
}

func handleExport(w http.ResponseWriter, r *http.Request) {
	sessMu.Lock()
	defer sessMu.Unlock()
	var sb strings.Builder
	sb.WriteString("# مجلس مينا للنماذج\n\n")
	if topic != "" {
		sb.WriteString("**الموضوع:** " + topic + "\n\n")
	}
	for _, m := range transcript {
		sb.WriteString("## " + m.Name + " — " + m.Time + "\n\n" + m.Text + "\n\n")
	}
	w.Header().Set("Content-Type", "text/markdown; charset=utf-8")
	w.Header().Set("Content-Disposition",
		"attachment; filename=\"mina-council-"+time.Now().Format("20060102-150405")+".md\"")
	_, _ = w.Write([]byte(sb.String()))
}

func randToken(n int) string {
	b := make([]byte, n)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

func authed(r *http.Request) bool {
	if authPassword == "" {
		return true
	}
	if h := r.Header.Get("Authorization"); strings.HasPrefix(h, "Bearer ") {
		return subtle.ConstantTimeCompare([]byte(strings.TrimPrefix(h, "Bearer ")),
			[]byte(authPassword)) == 1
	}
	c, err := r.Cookie("mina_council")
	if err != nil {
		return false
	}
	sessTokMu.Lock()
	defer sessTokMu.Unlock()
	exp, ok := sessTokens[c.Value]
	return ok && time.Now().Before(exp)
}

const loginHTML = `<!DOCTYPE html><html lang="ar" dir="rtl"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>مجلس مينا للنماذج — دخول</title><style>
body{font-family:"Segoe UI",Tahoma,sans-serif;background:#070b1d;color:#f4f6ff;
display:grid;place-items:center;min-height:100vh;margin:0}
.card{background:rgba(255,255,255,.06);border:1px solid rgba(255,255,255,.12);
border-radius:22px;padding:34px;width:min(380px,90vw);text-align:center}
h1{font-size:22px;margin:0 0 6px}p{color:#a9b4d8;font-size:14px;margin:0 0 20px}
input{width:100%;box-sizing:border-box;padding:14px;border-radius:13px;border:1px solid rgba(255,255,255,.16);
background:rgba(0,0,0,.3);color:#fff;font-size:16px;text-align:center;outline:none}
button{width:100%;margin-top:14px;padding:14px;border:none;border-radius:13px;cursor:pointer;
background:linear-gradient(135deg,#7c3aed,#0891b2);color:#fff;font-size:16px;font-weight:800}
.err{color:#fb7185;font-size:13.5px;min-height:20px;margin-top:10px}
</style></head><body><div class="card">
<h1>مجلس مينا للنماذج</h1><p>سيرفر خاص — ادخل كلمة السر عشان تشوف النماذج وهي بتتكلم</p>
<form id="f"><input type="password" id="pw" placeholder="كلمة السر" autocomplete="current-password">
<button>ادخل المجلس</button><div class="err" id="err"></div></form></div>
<script>
document.getElementById('f').addEventListener('submit',async e=>{
 e.preventDefault();
 const r=await fetch('/api/login',{method:'POST',headers:{'Content-Type':'application/json'},
   body:JSON.stringify({password:document.getElementById('pw').value})});
 if(r.ok){location.href='/';}
 else{document.getElementById('err').textContent='كلمة السر غلط، جرّب تاني';}
});
</script></body></html>`

func authMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/login" {
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			_, _ = w.Write([]byte(loginHTML))
			return
		}
		if r.URL.Path == "/api/login" && r.Method == "POST" {
			var req struct {
				Password string `json:"password"`
			}
			_ = json.NewDecoder(r.Body).Decode(&req)
			if authPassword == "" ||
				subtle.ConstantTimeCompare([]byte(req.Password), []byte(authPassword)) == 1 {
				tok := randToken(24)
				sessTokMu.Lock()
				sessTokens[tok] = time.Now().Add(7 * 24 * time.Hour)
				sessTokMu.Unlock()
				http.SetCookie(w, &http.Cookie{
					Name: "mina_council", Value: tok, Path: "/",
					HttpOnly: true, SameSite: http.SameSiteLaxMode,
					MaxAge: 7 * 24 * 3600,
				})
				writeJSON(w, 200, map[string]any{"ok": true})
			} else {
				time.Sleep(600 * time.Millisecond)
				writeJSON(w, 401, map[string]any{"ok": false})
			}
			return
		}
		if !authed(r) {
			if strings.HasPrefix(r.URL.Path, "/api/") {
				writeJSON(w, 401, map[string]any{"ok": false, "error": "login"})
			} else {
				http.Redirect(w, r, "/login", http.StatusFound)
			}
			return
		}
		next.ServeHTTP(w, r)
	})
}

func openBrowser(url string) {
	var cmd *exec.Cmd
	switch runtime.GOOS {
	case "windows":
		cmd = exec.Command("rundll32", "url.dll,FileProtocolHandler", url)
	case "darwin":
		cmd = exec.Command("open", url)
	default:
		cmd = exec.Command("xdg-open", url)
	}
	cmd.SysProcAttr = &syscall.SysProcAttr{}
	hideWindow(cmd.SysProcAttr)
	_ = cmd.Start()
}

func main() {
	loadConfig()
	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = w.Write(uiHTML)
	})
	mux.HandleFunc("/api/config", func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "POST" {
			handleSaveConfig(w, r)
		} else {
			handleGetConfig(w, r)
		}
	})
	mux.HandleFunc("/api/models", handleModels)
	mux.HandleFunc("/api/upload", handleUpload)
	mux.HandleFunc("/api/owner", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Name string `json:"name"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		req.Name = strings.TrimSpace(req.Name)
		if req.Name == "" {
			writeJSON(w, 400, map[string]any{"ok": false})
			return
		}
		cfgMu.Lock()
		cfg.Owner = req.Name
		saveConfig()
		cfgMu.Unlock()
		writeJSON(w, 200, map[string]any{"ok": true, "owner": req.Name})
	})
	mux.HandleFunc("/api/bridge/inbox", handleBridgeInbox)
	mux.HandleFunc("/api/bridge/say", handleBridgeSay)
	mux.HandleFunc("/api/files", handleFilesList)
	mux.HandleFunc("/api/file", handleFileDownload)
	mux.HandleFunc("/api/events", handleEvents)
	mux.HandleFunc("/api/export", handleExport)
	mux.HandleFunc("/api/run", func(w http.ResponseWriter, r *http.Request) {
		var req runRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		sessMu.Lock()
		already := running
		sessMu.Unlock()
		if already {
			writeJSON(w, 409, map[string]any{"ok": false, "error": "المجلس شغال بالفعل"})
			return
		}
		if req.Fresh {
			broadcast(Event{Type: "clear"})
		}
		go runSession(req)
		writeJSON(w, 200, map[string]any{"ok": true})
	})
	mux.HandleFunc("/api/stop", func(w http.ResponseWriter, r *http.Request) {
		sessMu.Lock()
		cancel := cancelRun
		sessMu.Unlock()
		if cancel != nil {
			cancel()
		}
		writeJSON(w, 200, map[string]any{"ok": true})
	})
	mux.HandleFunc("/api/inject", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Text  string `json:"text"`
			Name  string `json:"name"`
			Color string `json:"color"`
			Role  string `json:"role"` // owner | ai (default ai)
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		req.Text = strings.TrimSpace(req.Text)
		req.Name = strings.TrimSpace(req.Name)
		if req.Name == "" {
			req.Name = "مينا"
		}
		if len([]rune(req.Name)) > 30 {
			req.Name = string([]rune(req.Name)[:30])
		}
		if req.Color == "" {
			req.Color = "#34d399"
		}
		if req.Role != "owner" {
			req.Role = "ai"
		}
		if req.Role == "owner" && req.Name != "" {
			cfgMu.Lock()
			cfg.Owner = req.Name
			saveConfig()
			cfgMu.Unlock()
		}
		if req.Text == "" {
			writeJSON(w, 400, map[string]any{"ok": false})
			return
		}
		sessMu.Lock()
		isRunning := running
		if isRunning {
			injectQ = append(injectQ, req.Name+"\x00"+req.Color+"\x00"+req.Role+"\x00"+req.Text)
		}
		sessMu.Unlock()
		if !isRunning {
			m := addMessage(Message{Name: req.Name, Color: req.Color, Role: req.Role, Text: req.Text})
			broadcast(Event{Type: "msg_start", Message: &m})
			broadcast(Event{Type: "msg_done", Message: &m})
		}
		writeJSON(w, 200, map[string]any{"ok": true, "queued": isRunning})
	})
	mux.HandleFunc("/api/clear", func(w http.ResponseWriter, r *http.Request) {
		sessMu.Lock()
		if !running {
			transcript = nil
			topic = ""
		}
		sessMu.Unlock()
		broadcast(Event{Type: "clear"})
		writeJSON(w, 200, map[string]any{"ok": true})
	})
	mux.HandleFunc("/api/info", func(w http.ResponseWriter, r *http.Request) {
		subMu.Lock()
		viewers := len(subs)
		subMu.Unlock()
		writeJSON(w, 200, map[string]any{
			"serverMode": serverMode, "viewers": viewers,
			"people": peopleList(),
			"addr": listenAddr, "configPath": cfgPath,
		})
	})
	mux.HandleFunc("/api/quit", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, 200, map[string]any{"ok": true})
		go func() {
			time.Sleep(300 * time.Millisecond)
			os.Exit(0)
		}()
	})

	noOpen := false
	for _, arg := range os.Args[1:] {
		switch {
		case arg == "-no-open":
			noOpen = true
		case arg == "-server":
			serverMode = true
			listenAddr = "0.0.0.0:8790"
			noOpen = true
		case strings.HasPrefix(arg, "-addr="):
			listenAddr = strings.TrimPrefix(arg, "-addr=")
		case strings.HasPrefix(arg, "-password="):
			authPassword = strings.TrimPrefix(arg, "-password=")
		}
	}
	if pw := os.Getenv("MINA_COUNCIL_PASSWORD"); pw != "" && authPassword == "" {
		authPassword = pw
	}
	if port := os.Getenv("PORT"); port != "" {
		serverMode = true
		noOpen = true
		listenAddr = "0.0.0.0:" + port
	}
	// A server reachable beyond this machine must never be open.
	if serverMode && authPassword == "" {
		authPassword = randToken(5)
		fmt.Println("اتولدت كلمة سر للسيرفر:", authPassword)
		fmt.Println("احفظها، ولو عايز كلمة سر من اختيارك شغّل بـ -password=كلمتك")
	}
	ln, err := net.Listen("tcp", listenAddr)
	if err != nil {
		if !serverMode {
			openBrowser("http://" + listenAddr)
		} else {
			fmt.Println("معرفش يفتح البورت:", err)
		}
		return
	}
	fmt.Println("مجلس مينا للنماذج شغال على http://" + listenAddr)
	if serverMode {
		fmt.Println("وضع السيرفر الخاص: افتح العنوان ده من أي جهاز وادخل كلمة السر")
	}
	if !noOpen {
		go func() {
			time.Sleep(400 * time.Millisecond)
			openBrowser("http://" + listenAddr)
		}()
	}
	_ = http.Serve(ln, authMiddleware(mux))
}
