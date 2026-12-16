package main

// Shared workspace: models and Mina exchange real files here — images,
// videos and documents. Models create files, send them to each other,
// read them, and command each other (ask / assign) through directives
// the server actually executes.

import (
	"bytes"
	"compress/zlib"
	"context"
	"encoding/base64"
	"fmt"
	"io"
	"mime"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"
	"unicode/utf8"
)

type FileRef struct {
	Name   string   `json:"name"`
	Size   int64    `json:"size"`
	Kind   string   `json:"kind"` // image | video | doc | other
	Frames []string `json:"frames,omitempty"`
}

func workspaceDir() string {
	d := filepath.Join(dataDir, "workspace")
	_ = os.MkdirAll(d, 0o755)
	return d
}

func fileKind(name string) string {
	switch strings.ToLower(filepath.Ext(name)) {
	case ".png", ".jpg", ".jpeg", ".gif", ".webp", ".bmp", ".svg":
		return "image"
	case ".mp4", ".webm", ".mov", ".mkv", ".avi":
		return "video"
	case ".txt", ".md", ".pdf", ".doc", ".docx", ".csv", ".json",
		".html", ".htm", ".xml", ".log", ".rtf", ".odt", ".xls", ".xlsx", ".ppt", ".pptx":
		return "doc"
	}
	return "other"
}

func safeName(name string) string {
	name = filepath.Base(strings.TrimSpace(name))
	name = strings.ReplaceAll(name, "/", "_")
	name = strings.ReplaceAll(name, "\\", "_")
	if name == "" || name == "." || strings.HasPrefix(name, ".") {
		name = "file-" + time.Now().Format("150405")
	}
	return name
}

func refFor(name string) (FileRef, bool) {
	name = safeName(name)
	fi, err := os.Stat(filepath.Join(workspaceDir(), name))
	if err != nil || fi.IsDir() {
		return FileRef{}, false
	}
	ref := FileRef{Name: name, Size: fi.Size(), Kind: fileKind(name)}
	if ref.Kind == "video" {
		ref.Frames = videoFrames(name)
	}
	return ref, true
}

func listWorkspace() []FileRef {
	entries, _ := os.ReadDir(workspaceDir())
	var out []FileRef
	for _, e := range entries {
		if e.IsDir() || strings.HasPrefix(e.Name(), ".") {
			continue
		}
		if ref, ok := refFor(e.Name()); ok {
			out = append(out, ref)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

func saveWorkspaceFile(name string, data []byte) (FileRef, error) {
	name = safeName(name)
	// Avoid overwriting: add a suffix when the name is taken by other content.
	path := filepath.Join(workspaceDir(), name)
	if existing, err := os.ReadFile(path); err == nil && !bytes.Equal(existing, data) {
		ext := filepath.Ext(name)
		base := strings.TrimSuffix(name, ext)
		name = base + "-" + time.Now().Format("150405") + ext
		path = filepath.Join(workspaceDir(), name)
	}
	if err := os.WriteFile(path, data, 0o644); err != nil {
		return FileRef{}, err
	}
	ref, _ := refFor(name)
	return ref, nil
}

// videoFrames extracts up to 4 stills with ffmpeg when available, so
// vision models can actually see what is in a shared video.
func videoFrames(name string) []string {
	dir := filepath.Join(workspaceDir(), ".frames",
		strings.TrimSuffix(name, filepath.Ext(name)))
	if entries, err := os.ReadDir(dir); err == nil && len(entries) > 0 {
		var out []string
		for _, e := range entries {
			out = append(out, ".frames/"+filepath.Base(dir)+"/"+e.Name())
		}
		sort.Strings(out)
		return out
	}
	ffmpeg, err := exec.LookPath("ffmpeg")
	if err != nil {
		return nil
	}
	_ = os.MkdirAll(dir, 0o755)
	cmd := exec.Command(ffmpeg, "-y", "-i", filepath.Join(workspaceDir(), name),
		"-vf", "fps=1/8,scale=640:-1", "-frames:v", "4",
		filepath.Join(dir, "frame%01d.jpg"))
	cmd.SysProcAttr = &syscall.SysProcAttr{}
	hideWindow(cmd.SysProcAttr)
	if err := cmd.Run(); err != nil {
		return nil
	}
	return videoFrames(name)
}

// extractText returns readable text for documents models receive.
func extractText(name string, limit int) string {
	path := filepath.Join(workspaceDir(), safeName(name))
	data, err := os.ReadFile(path)
	if err != nil {
		return ""
	}
	ext := strings.ToLower(filepath.Ext(name))
	var text string
	switch ext {
	case ".pdf":
		text = pdfText(data)
	case ".txt", ".md", ".csv", ".json", ".html", ".htm", ".xml",
		".log", ".svg", ".rtf", ".js", ".py", ".go", ".css":
		if utf8.Valid(data) {
			text = string(data)
		}
	default:
		if utf8.Valid(data) && len(data) < 1<<20 {
			text = string(data)
		}
	}
	text = strings.TrimSpace(text)
	if len([]rune(text)) > limit {
		text = string([]rune(text)[:limit]) + "\n…(اتقص باقي الملف)"
	}
	return text
}

// pdfText is a small best-effort extractor: inflate streams and pull
// the strings shown by Tj/TJ operators. Good enough for shared docs.
func pdfText(data []byte) string {
	var out strings.Builder
	rest := data
	for {
		i := bytes.Index(rest, []byte("stream"))
		if i < 0 {
			break
		}
		rest = rest[i+len("stream"):]
		rest = bytes.TrimPrefix(rest, []byte("\r\n"))
		rest = bytes.TrimPrefix(rest, []byte("\n"))
		j := bytes.Index(rest, []byte("endstream"))
		if j < 0 {
			break
		}
		chunk := rest[:j]
		rest = rest[j:]
		r, err := zlib.NewReader(bytes.NewReader(chunk))
		if err != nil {
			continue
		}
		plain, err := io.ReadAll(io.LimitReader(r, 4<<20))
		_ = r.Close()
		if err != nil {
			continue
		}
		for _, m := range regexp.MustCompile(`\((?:\\.|[^\\()])*\)\s*Tj`).FindAll(plain, -1) {
			s := string(m)
			s = s[1:strings.LastIndex(s, ")")]
			s = strings.ReplaceAll(s, `\(` , "(")
			s = strings.ReplaceAll(s, `\)`, ")")
			out.WriteString(s)
			out.WriteString(" ")
		}
		if out.Len() > 20000 {
			break
		}
	}
	return out.String()
}

type imgRef struct {
	Path string
	Mime string
}

func imageDataURI(im imgRef) string {
	data, err := os.ReadFile(im.Path)
	if err != nil {
		return ""
	}
	return "data:" + im.Mime + ";base64," + base64.StdEncoding.EncodeToString(data)
}

func imageBase64(im imgRef) string {
	data, err := os.ReadFile(im.Path)
	if err != nil {
		return ""
	}
	return base64.StdEncoding.EncodeToString(data)
}

// fileContext turns shared files into model-visible context: text for
// documents, real image inputs for pictures and video frames.
func fileContext(files []FileRef) (string, []imgRef) {
	var notes []string
	var images []imgRef
	for _, f := range files {
		switch f.Kind {
		case "image":
			if strings.HasSuffix(strings.ToLower(f.Name), ".svg") {
				if t := extractText(f.Name, 4000); t != "" {
					notes = append(notes, "صورة SVG اسمها «"+f.Name+"» وكودها:\n"+t)
				}
			} else {
				m := mime.TypeByExtension(filepath.Ext(f.Name))
				if m == "" {
					m = "image/jpeg"
				}
				images = append(images, imgRef{
					Path: filepath.Join(workspaceDir(), f.Name), Mime: m})
				notes = append(notes, "مرفقة صورة اسمها «"+f.Name+"» — بص عليها وعلّق على اللي شايفه فيها.")
			}
		case "video":
			notes = append(notes, "مرفق فيديو اسمه «"+f.Name+"».")
			if len(f.Frames) > 0 {
				notes = append(notes, "دي لقطات من الفيديو مرفقة كصور — بص عليها واوصف اللي بيحصل.")
				for _, fr := range f.Frames {
					images = append(images, imgRef{
						Path: filepath.Join(workspaceDir(), fr), Mime: "image/jpeg"})
				}
			} else {
				notes = append(notes, "(معرفناش نطلع لقطات من الفيديو على الجهاز ده، فانت شايف اسمه بس.)")
			}
		default:
			if t := extractText(f.Name, 7000); t != "" {
				notes = append(notes, "مستند اسمه «"+f.Name+"» ومحتواه:\n"+t)
			} else {
				notes = append(notes, "مرفق ملف اسمه «"+f.Name+"» (نوعه مش مقروء كنص).")
			}
		}
	}
	return strings.Join(notes, "\n\n"), images
}

// ---------- Directives: models controlling each other ----------

var (
	reCreateDoc = regexp.MustCompile(`(?s)\[\[create-doc:([^\]]+)\]\](.*?)\[\[/create-doc\]\]`)
	reSendFile  = regexp.MustCompile(`\[\[send-file:([^:\]]+)(?::([^\]]+))?\]\]`)
	reReadFile  = regexp.MustCompile(`\[\[read-file:([^\]]+)\]\]`)
	reAsk       = regexp.MustCompile(`\[\[ask:([^:\]]+):([^\]]+)\]\]`)
	reAssign    = regexp.MustCompile(`\[\[assign:([^:\]]+):([^\]]+)\]\]`)
)

var cmdBudget int // commands left in this run, guarded by sessMu

func agentByName(name string) (Agent, bool) {
	name = strings.TrimSpace(name)
	cfgMu.Lock()
	defer cfgMu.Unlock()
	for _, a := range cfg.Agents {
		if a.Name == name {
			return a, true
		}
	}
	for _, a := range cfg.Agents {
		if strings.Contains(a.Name, name) || strings.Contains(name, a.Name) {
			return a, true
		}
	}
	return Agent{}, false
}

func systemNote(text string, files []FileRef) {
	m := addMessage(Message{Name: "المجلس", Role: "system", Text: text, Files: files})
	broadcast(Event{Type: "msg_start", Message: &m})
	broadcast(Event{Type: "msg_done", Message: &m})
}

func lastAgentText(agentID string) string {
	sessMu.Lock()
	defer sessMu.Unlock()
	for i := len(transcript) - 1; i >= 0; i-- {
		if transcript[i].AgentID == agentID && transcript[i].Role == "agent" {
			return transcript[i].Text
		}
	}
	return ""
}

// processDirectives executes the commands inside an agent's reply and
// returns a results summary for the agent's follow-up turn.
func processDirectives(ctx context.Context, self Agent, msgID, text string, depth int) string {
	var results []string
	spend := func() bool {
		sessMu.Lock()
		defer sessMu.Unlock()
		if cmdBudget <= 0 {
			return false
		}
		cmdBudget--
		return true
	}

	for _, m := range reCreateDoc.FindAllStringSubmatch(text, -1) {
		if !spend() {
			break
		}
		name, content := strings.TrimSpace(m[1]), strings.TrimSpace(m[2])
		ref, err := saveWorkspaceFile(name, []byte(content))
		if err != nil {
			results = append(results, "معرفتش أنشئ الملف "+name)
			continue
		}
		attachFiles(msgID, []FileRef{ref})
		systemNote("📎 "+self.Name+" أنشأ ملف «"+ref.Name+"» وحطه في المساحة المشتركة", []FileRef{ref})
		results = append(results, "الملف «"+ref.Name+"» اتنشئ واتشارك مع المجلس كله.")
	}
	for _, m := range reSendFile.FindAllStringSubmatch(text, -1) {
		if !spend() {
			break
		}
		name, to := strings.TrimSpace(m[1]), strings.TrimSpace(m[2])
		ref, ok := refFor(name)
		if !ok {
			results = append(results, "الملف «"+name+"» مش موجود في المساحة المشتركة.")
			continue
		}
		who := "المجلس كله"
		if to != "" {
			who = to
		}
		systemNote("📤 "+self.Name+" بعت ملف «"+ref.Name+"» لـ"+who, []FileRef{ref})
		results = append(results, "الملف «"+ref.Name+"» اتبعت لـ"+who+" وهيشوفه في دوره.")
	}
	for _, m := range reReadFile.FindAllStringSubmatch(text, -1) {
		if !spend() {
			break
		}
		name := strings.TrimSpace(m[1])
		ref, ok := refFor(name)
		if !ok {
			results = append(results, "الملف «"+name+"» مش موجود.")
			continue
		}
		note, _ := fileContext([]FileRef{ref})
		systemNote("📖 "+self.Name+" قرا ملف «"+ref.Name+"»", nil)
		results = append(results, "محتوى «"+ref.Name+"»:\n"+note)
	}
	for _, m := range reAsk.FindAllStringSubmatch(text, -1) {
		if !spend() || depth >= 2 {
			break
		}
		target, ok := agentByName(m[1])
		if !ok || target.ID == self.ID {
			results = append(results, "معرفتش أوصل للنموذج «"+strings.TrimSpace(m[1])+"».")
			continue
		}
		q := strings.TrimSpace(m[2])
		systemNote("❓ "+self.Name+" سأل "+target.Name+": "+q, nil)
		speak(ctx, target, self.Name+" بيسألك مباشرة: "+q+" — جاوب على سؤاله هو بالذات.", "", depth+1)
		results = append(results, "رد "+target.Name+" على سؤالك:\n"+lastAgentText(target.ID))
	}
	for _, m := range reAssign.FindAllStringSubmatch(text, -1) {
		if !spend() || depth >= 2 {
			break
		}
		target, ok := agentByName(m[1])
		if !ok || target.ID == self.ID {
			results = append(results, "معرفتش أوصل للنموذج «"+strings.TrimSpace(m[1])+"».")
			continue
		}
		task := strings.TrimSpace(m[2])
		systemNote("🎯 "+self.Name+" كلّف "+target.Name+" بمهمة: "+task, nil)
		speak(ctx, target, self.Name+" كلّفك بمهمة: "+task+" — نفذها واعرض النتيجة، ولو النتيجة ملف أنشئه بأمر create-doc.", "", depth+1)
		results = append(results, "نتيجة مهمة "+target.Name+":\n"+lastAgentText(target.ID))
	}
	return strings.Join(results, "\n\n")
}

func attachFiles(msgID string, files []FileRef) {
	sessMu.Lock()
	for i := range transcript {
		if transcript[i].ID == msgID {
			transcript[i].Files = append(transcript[i].Files, files...)
		}
	}
	sessMu.Unlock()
	broadcast(Event{Type: "msg_files",
		Message: &Message{ID: msgID, Files: files}})
}

const protocolText = `تقدر تتحكم وتتبادل ملفات مع باقي النماذج بأوامر تكتبها جوه ردك والسيرفر هينفذها فعلًا:
- إنشاء ملف ومشاركته: [[create-doc:اسم-الملف.md]]محتوى الملف هنا[[/create-doc]] (ينفع .md و.txt و.svg لو عايز ترسم صورة، و.html و.csv و.json)
- إرسال ملف موجود لزميل: [[send-file:اسم-الملف:اسم-الزميل]]
- قراءة ملف: [[read-file:اسم-الملف]]
- سؤال زميل مباشرة وهيرد عليك: [[ask:اسم-الزميل:سؤالك]]
- تكليف زميل بمهمة وهينفذها: [[assign:اسم-الزميل:المهمة]]
استخدم الأوامر لما تفيد فعلًا، ومتزودش عن أمرين في الرد الواحد.`

func workspaceListing() string {
	files := listWorkspace()
	if len(files) == 0 {
		return "المساحة المشتركة فاضية لسه."
	}
	var names []string
	for _, f := range files {
		names = append(names, f.Name+" ("+strconv.FormatInt(f.Size/1024+1, 10)+"KB)")
	}
	return "الملفات اللي في المساحة المشتركة دلوقتي: " + strings.Join(names, "، ")
}

// ---------- Upload / download endpoints ----------

func handleUpload(w http.ResponseWriter, r *http.Request) {
	if err := r.ParseMultipartForm(64 << 20); err != nil {
		writeJSON(w, 400, map[string]any{"ok": false, "error": "الرفع فشل"})
		return
	}
	var refs []FileRef
	for _, fh := range r.MultipartForm.File["files"] {
		if fh.Size > 50<<20 {
			continue
		}
		f, err := fh.Open()
		if err != nil {
			continue
		}
		data, err := io.ReadAll(io.LimitReader(f, 50<<20))
		_ = f.Close()
		if err != nil {
			continue
		}
		ref, err := saveWorkspaceFile(fh.Filename, data)
		if err == nil {
			refs = append(refs, ref)
		}
	}
	if len(refs) == 0 {
		writeJSON(w, 400, map[string]any{"ok": false, "error": "مفيش ملفات اترفعت (الحد ٥٠ ميجا للملف)"})
		return
	}
	var names []string
	for _, ref := range refs {
		names = append(names, "«"+ref.Name+"»")
	}
	sender := strings.TrimSpace(r.FormValue("name"))
	if sender == "" {
		sender = "مينا"
	}
	if len([]rune(sender)) > 30 {
		sender = string([]rune(sender)[:30])
	}
	color := r.FormValue("color")
	if color == "" {
		color = "#34d399"
	}
	role := r.FormValue("role")
	if role != "owner" {
		role = "ai"
	}
	m := addMessage(Message{Name: sender, Color: color, Role: role,
		Text: "بعت للمجلس: " + strings.Join(names, "، "), Files: refs})
	broadcast(Event{Type: "msg_start", Message: &m})
	broadcast(Event{Type: "msg_done", Message: &m})
	writeJSON(w, 200, map[string]any{"ok": true, "files": refs})
}

func handleFilesList(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, 200, map[string]any{"ok": true, "files": listWorkspace()})
}

func handleFileDownload(w http.ResponseWriter, r *http.Request) {
	name := r.URL.Query().Get("name")
	// Frames live under .frames/<video>/frameN.jpg
	clean := filepath.Clean("/" + name)
	path := filepath.Join(workspaceDir(), clean)
	if !strings.HasPrefix(path, workspaceDir()) {
		http.NotFound(w, r)
		return
	}
	data, err := os.ReadFile(path)
	if err != nil {
		http.NotFound(w, r)
		return
	}
	ct := mime.TypeByExtension(filepath.Ext(path))
	if ct == "" {
		ct = http.DetectContentType(data)
	}
	w.Header().Set("Content-Type", ct)
	if r.URL.Query().Get("dl") == "1" {
		w.Header().Set("Content-Disposition",
			fmt.Sprintf("attachment; filename*=UTF-8''%s", filepath.Base(path)))
	}
	_, _ = w.Write(data)
}
