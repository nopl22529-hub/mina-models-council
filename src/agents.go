package main

// Cloud-agent connectors: council members that are full agents with
// their own tools and computers, not just chat models.
//   - manus:  Manus official API v2 (task.create + poll listMessages)
//   - cli:    a local agent CLI (Claude Code, Codex, Gemini CLI, ...)
//             running in the shared workspace with its own tools
//   - bridge: an external cloud agent that joins by itself over HTTP
//             (polls its inbox, posts its replies) — this is how an
//             agent like Muse can sit in the council when it can
//             reach the server.

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os/exec"
	"strings"
	"sync"
	"syscall"
	"time"
)

func flattenHistory(system string, history []chatMsg) string {
	var sb strings.Builder
	if system != "" {
		sb.WriteString(system + "\n\n")
	}
	sb.WriteString("دي المحادثة اللي حصلت في المجلس لحد دلوقتي:\n\n")
	for _, h := range history {
		role := h.Role
		if role == "assistant" {
			role = "انت (ردك اللي فات)"
		}
		sb.WriteString("[" + role + "] " + h.Text + "\n\n")
	}
	sb.WriteString("دلوقتي دورك: رد على المجلس بكلامك انت، ونفّذ أي شغل مطلوب منك بأدواتك.")
	out := sb.String()
	if len([]rune(out)) > 15000 {
		out = string([]rune(out)[:15000])
	}
	return out
}

// ---------- Manus (official API v2) ----------

func callManus(ctx context.Context, p Provider, profile, system string,
	history []chatMsg, onDelta func(string)) (string, error) {
	base := strings.TrimSuffix(p.BaseURL, "/")
	if base == "" {
		base = "https://api.manus.ai"
	}
	if profile == "" {
		profile = "standard"
	}
	body, _ := json.Marshal(map[string]any{
		"message":       map[string]any{"content": flattenHistory(system, history)},
		"agent_profile": profile,
		"title":         "مجلس مينا للنماذج",
	})
	req, _ := http.NewRequestWithContext(ctx, "POST", base+"/v2/task.create",
		bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("x-manus-api-key", p.APIKey)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return "", err
	}
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	resp.Body.Close()
	if resp.StatusCode >= 300 {
		return "", fmt.Errorf("Manus HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	var created struct {
		TaskID  string `json:"task_id"`
		TaskURL string `json:"task_url"`
	}
	if err := json.Unmarshal(raw, &created); err != nil || created.TaskID == "" {
		return "", fmt.Errorf("Manus: رد مش مفهوم من إنشاء المهمة: %s", strings.TrimSpace(string(raw)))
	}
	if created.TaskURL != "" {
		onDelta("（Manus بدأ الشغل: " + created.TaskURL + "）\n\n")
	}

	seen := map[string]bool{}
	var full strings.Builder
	deadline := time.Now().Add(15 * time.Minute)
	for {
		select {
		case <-ctx.Done():
			return full.String(), ctx.Err()
		case <-time.After(5 * time.Second):
		}
		if time.Now().After(deadline) {
			return full.String(), fmt.Errorf("Manus خد وقت طويل قوي ولسه مخلصش")
		}
		pollReq, _ := http.NewRequestWithContext(ctx, "GET",
			base+"/v2/task.listMessages?task_id="+created.TaskID, nil)
		pollReq.Header.Set("x-manus-api-key", p.APIKey)
		pollResp, err := http.DefaultClient.Do(pollReq)
		if err != nil {
			continue
		}
		pollRaw, _ := io.ReadAll(io.LimitReader(pollResp.Body, 4<<20))
		pollResp.Body.Close()
		if pollResp.StatusCode >= 300 {
			continue
		}
		var doc any
		if json.Unmarshal(pollRaw, &doc) != nil {
			continue
		}
		status := ""
		var texts []string
		walkManus(doc, &status, &texts)
		for _, t := range texts {
			t = strings.TrimSpace(t)
			if t == "" || seen[t] {
				continue
			}
			seen[t] = true
			full.WriteString(t + "\n\n")
			onDelta(t + "\n\n")
		}
		switch status {
		case "stopped", "completed":
			if full.Len() == 0 {
				onDelta("（Manus خلّص من غير ما يبعت نص — شوف المهمة على رابطه）")
			}
			return full.String(), nil
		case "error", "failed":
			return full.String(), fmt.Errorf("Manus وقع في خطأ أثناء الشغل")
		case "waiting":
			onDelta("\n（Manus مستني تأكيد أو رد منك في صفحته）")
			return full.String(), nil
		}
	}
}

// walkManus tolerantly extracts assistant texts and the agent status
// from task.listMessages payloads.
func walkManus(v any, status *string, texts *[]string) {
	switch node := v.(type) {
	case map[string]any:
		if s, ok := node["agent_status"].(string); ok {
			*status = s
		}
		typ, _ := node["type"].(string)
		role, _ := node["role"].(string)
		if typ == "assistant_message" || role == "assistant" {
			if t, ok := node["text"].(string); ok {
				*texts = append(*texts, t)
			}
			if c, ok := node["content"].(string); ok {
				*texts = append(*texts, c)
			}
		}
		for _, child := range node {
			walkManus(child, status, texts)
		}
	case []any:
		for _, child := range node {
			walkManus(child, status, texts)
		}
	}
}

// ---------- Local agent CLI (Claude Code / Codex / Gemini CLI) ----------

func callCLI(ctx context.Context, p Provider, model, system string,
	history []chatMsg, onDelta func(string)) (string, error) {
	command := strings.TrimSpace(p.BaseURL)
	if command == "" {
		return "", fmt.Errorf("اكتب أمر تشغيل الوكيل في إعدادات المزوّد (مثلًا: claude -p)")
	}
	prompt := flattenHistory(system, history) +
		"\n\nانت شغال جوه مجلد المساحة المشتركة للمجلس: اقرا واكتب ملفاتك هنا، والملفات اللي تعملها هتظهر لباقي المجلس."
	parts := strings.Fields(command)
	args := parts[1:]
	useStdin := true
	for i, a := range args {
		if a == "{prompt}" {
			args[i] = prompt
			useStdin = false
		}
	}
	if model != "" && !strings.Contains(command, "{model}") {
		// Model field is informational for CLI agents unless templated.
	} else {
		for i, a := range args {
			args[i] = strings.ReplaceAll(a, "{model}", model)
		}
	}
	cmd := exec.CommandContext(ctx, parts[0], args...)
	cmd.Dir = workspaceDir()
	cmd.SysProcAttr = &syscall.SysProcAttr{}
	hideWindow(cmd.SysProcAttr)
	if useStdin {
		cmd.Stdin = strings.NewReader(prompt)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return "", err
	}
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		return "", fmt.Errorf("معرفش يشغّل «%s» — اتأكد إنه متثبت على الجهاز: %w", parts[0], err)
	}
	var full strings.Builder
	sc := bufio.NewScanner(stdout)
	sc.Buffer(make([]byte, 64*1024), 1024*1024)
	for sc.Scan() {
		line := sc.Text() + "\n"
		full.WriteString(line)
		onDelta(line)
	}
	if err := cmd.Wait(); err != nil {
		if ctx.Err() != nil {
			return full.String(), ctx.Err()
		}
		msg := strings.TrimSpace(stderr.String())
		if len(msg) > 500 {
			msg = msg[:500]
		}
		return full.String(), fmt.Errorf("الوكيل وقف بخطأ: %s", msg)
	}
	return full.String(), nil
}

// ---------- Bridge: external cloud agent joins by itself ----------

type bridgeSlot struct {
	prompt string
	reply  chan string
}

var (
	bridgeMu    sync.Mutex
	bridgeSlots = map[string]*bridgeSlot{}
)

func callBridge(ctx context.Context, agentName, system string,
	history []chatMsg, onDelta func(string)) (string, error) {
	slot := &bridgeSlot{
		prompt: flattenHistory(system, history),
		reply:  make(chan string, 1),
	}
	bridgeMu.Lock()
	bridgeSlots[agentName] = slot
	bridgeMu.Unlock()
	defer func() {
		bridgeMu.Lock()
		delete(bridgeSlots, agentName)
		bridgeMu.Unlock()
	}()
	onDelta("（مستني " + agentName + " يدخل المجلس ويرد…）\n\n")
	select {
	case <-ctx.Done():
		return "", ctx.Err()
	case text := <-slot.reply:
		onDelta(text)
		return text, nil
	case <-time.After(10 * time.Minute):
		return "", fmt.Errorf("%s مدخلش المجلس في الوقت ده — اتأكد إنه واصل للسيرفر وبيسحب من صندوقه", agentName)
	}
}

// GET /api/bridge/inbox?agent=NAME — the external agent polls its turn.
func handleBridgeInbox(w http.ResponseWriter, r *http.Request) {
	name := strings.TrimSpace(r.URL.Query().Get("agent"))
	bridgeMu.Lock()
	slot := bridgeSlots[name]
	bridgeMu.Unlock()
	if slot == nil {
		writeJSON(w, 200, map[string]any{"ok": true, "waiting": false})
		return
	}
	writeJSON(w, 200, map[string]any{
		"ok": true, "waiting": true, "prompt": slot.prompt,
		"files": listWorkspace(),
	})
}

// POST /api/bridge/say {agent, text} — reply to a pending turn, or
// speak proactively in the council at any time.
func handleBridgeSay(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Agent string `json:"agent"`
		Text  string `json:"text"`
		Color string `json:"color"`
	}
	_ = json.NewDecoder(r.Body).Decode(&req)
	req.Agent = strings.TrimSpace(req.Agent)
	req.Text = strings.TrimSpace(req.Text)
	if req.Agent == "" || req.Text == "" {
		writeJSON(w, 400, map[string]any{"ok": false})
		return
	}
	bridgeMu.Lock()
	slot := bridgeSlots[req.Agent]
	bridgeMu.Unlock()
	if slot != nil {
		select {
		case slot.reply <- req.Text:
			writeJSON(w, 200, map[string]any{"ok": true, "delivered": "turn"})
			return
		default:
		}
	}
	color := req.Color
	if color == "" {
		color = "#a78bfa"
	}
	m := addMessage(Message{Name: req.Agent, Color: color, Role: "agent", Text: req.Text})
	broadcast(Event{Type: "msg_start", Message: &m})
	broadcast(Event{Type: "msg_done", Message: &m})
	writeJSON(w, 200, map[string]any{"ok": true, "delivered": "council"})
}
