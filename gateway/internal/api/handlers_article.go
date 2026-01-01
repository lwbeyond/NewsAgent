package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"html"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"time"
)

type fetchDiagnostic struct {
	Stage     string `json:"stage"`
	URL       string `json:"url"`
	OK        bool   `json:"ok"`
	Status    int    `json:"http_status,omitempty"`
	ErrorType string `json:"error_type,omitempty"`
	Error     string `json:"error,omitempty"`
	Hint      string `json:"hint,omitempty"`
	ElapsedMS int64  `json:"elapsed_ms"`
	Bytes     int    `json:"bytes,omitempty"`
}

func (s *Server) handleArticlePreview(w http.ResponseWriter, r *http.Request) {
	var req struct {
		URL string `json:"url"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON body")
		return
	}
	req.URL = strings.TrimSpace(req.URL)
	if req.URL == "" {
		writeError(w, http.StatusBadRequest, "url is required")
		return
	}
	parsed, err := url.Parse(req.URL)
	if err != nil || parsed.Scheme == "" || parsed.Host == "" {
		writeError(w, http.StatusBadRequest, "valid http url is required")
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), 25*time.Second)
	defer cancel()

	preview, warnings := fetchArticlePreview(ctx, req.URL)
	preview["url"] = req.URL
	preview["warnings"] = warnings
	writeJSON(w, http.StatusOK, preview)
}

func fetchArticlePreview(ctx context.Context, sourceURL string) (map[string]any, []string) {
	warnings := []string{}
	diagnostics := []fetchDiagnostic{}
	rawHTML, directDiagnostic := fetchURLWithDiagnostic(ctx, "direct_fetch", sourceURL, 12*time.Second)
	diagnostics = append(diagnostics, directDiagnostic)
	if !directDiagnostic.OK {
		warnings = append(warnings, "direct_fetch_failed: "+directDiagnostic.Error)
		if fallbackURL := jinaURL(sourceURL); fallbackURL != "" {
			var fallbackDiagnostic fetchDiagnostic
			rawHTML, fallbackDiagnostic = fetchURLWithDiagnostic(ctx, "jina_fallback", fallbackURL, 20*time.Second)
			diagnostics = append(diagnostics, fallbackDiagnostic)
			if !fallbackDiagnostic.OK {
				warnings = append(warnings, "jina_fetch_failed: "+fallbackDiagnostic.Error)
			}
		}
	}
	if rawHTML == "" {
		return map[string]any{
			"title":       "",
			"text":        "",
			"image_urls":  []string{},
			"diagnostics": diagnostics,
		}, warnings
	}

	title := stripHTML(firstMatch(rawHTML, `(?is)<title[^>]*>(.*?)</title>`))
	description := matchMeta(rawHTML, "description")
	if description == "" {
		description = matchMeta(rawHTML, "og:description")
	}
	imageURLs := collectImageURLs(rawHTML, sourceURL)
	paragraphs := []string{}
	for _, match := range regexp.MustCompile(`(?is)<p[^>]*>(.*?)</p>`).FindAllStringSubmatch(rawHTML, -1) {
		text := stripHTML(match[1])
		if len([]rune(text)) > 40 {
			paragraphs = append(paragraphs, text)
		}
		if len(paragraphs) >= 12 {
			break
		}
	}
	parts := []string{}
	for _, value := range append([]string{title, description}, paragraphs...) {
		if strings.TrimSpace(value) != "" {
			parts = append(parts, strings.TrimSpace(value))
		}
	}
	return map[string]any{
		"title":       title,
		"text":        strings.Join(parts, "\n\n"),
		"image_urls":  imageURLs,
		"diagnostics": diagnostics,
	}, warnings
}

func fetchURLWithDiagnostic(ctx context.Context, stage string, target string, timeout time.Duration) (bodyText string, diagnostic fetchDiagnostic) {
	started := time.Now()
	diagnostic = fetchDiagnostic{
		Stage: stage,
		URL:   target,
	}
	defer func() {
		diagnostic.ElapsedMS = time.Since(started).Milliseconds()
	}()

	requestCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	request, err := http.NewRequestWithContext(requestCtx, http.MethodGet, target, nil)
	if err != nil {
		diagnostic.ErrorType = "invalid_request"
		diagnostic.Error = err.Error()
		diagnostic.Hint = "URL 鏍煎紡鏃犳硶鏋勯€犺姹傦紝璇锋鏌ラ摼鎺ユ槸鍚﹀畬鏁淬€?"
		return "", diagnostic
	}
	request.Header.Set("user-agent", "Mozilla/5.0 NewsAgent/0.1")
	request.Header.Set("accept", "text/html,application/xhtml+xml,text/plain")
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		diagnostic.ErrorType, diagnostic.Hint = classifyFetchError(err)
		diagnostic.Error = err.Error()
		return "", diagnostic
	}
	defer response.Body.Close()
	diagnostic.Status = response.StatusCode
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		diagnostic.ErrorType = "http_status"
		diagnostic.Error = fmt.Sprintf("status %d", response.StatusCode)
		diagnostic.Hint = httpStatusHint(response.StatusCode)
		return "", diagnostic
	}
	body, err := io.ReadAll(io.LimitReader(response.Body, 1_500_000))
	if err != nil {
		diagnostic.ErrorType = "read_body"
		diagnostic.Error = err.Error()
		diagnostic.Hint = "閾炬帴宸叉墦寮€锛屼絾璇诲彇姝ｆ枃澶辫触锛屽彲鑳芥槸鏈嶅姟绔腑鏂垨鍝嶅簲杩囧ぇ銆?"
		return "", diagnostic
	}
	diagnostic.OK = true
	diagnostic.Bytes = len(body)
	return string(body), diagnostic
}

func classifyFetchError(err error) (string, string) {
	message := strings.ToLower(err.Error())
	switch {
	case errors.Is(err, context.DeadlineExceeded) || strings.Contains(message, "timeout") || strings.Contains(message, "deadline exceeded"):
		return "timeout", "鎶撳彇瓒呮椂銆傚父瑙佸師鍥犳槸鐩爣绔欐參銆佸浗鍐呯綉缁滅洿杩炰笉閫氾紝鎴栦唬鐞嗘病鏈夌敓鏁堛€?"
	case strings.Contains(message, "proxyconnect") || strings.Contains(message, "proxy"):
		return "proxy", "浠ｇ悊杩炴帴澶辫触銆傝妫€鏌?HTTP_PROXY/HTTPS_PROXY 鏄惁鍙敤锛屾棫 demo 閲岄亣鍒扮殑浠ｇ悊闂閫氬父浼氳惤鍦ㄨ繖閲屻€?"
	case strings.Contains(message, "no such host") || strings.Contains(message, "server misbehaving"):
		return "dns", "DNS 瑙ｆ瀽澶辫触銆傝纭鏈哄櫒鑳借В鏋愯鍩熷悕锛屽繀瑕佹椂閰嶇疆浠ｇ悊鎴?DNS銆?"
	case strings.Contains(message, "connectex") || strings.Contains(message, "connection refused") || strings.Contains(message, "actively refused"):
		return "connection", "TCP 杩炴帴澶辫触銆傚彲鑳芥槸鏈満缃戠粶銆佷唬鐞嗙鍙ｃ€佺洰鏍囩珯鎷︽埅鎴栨湇鍔′笉鍙揪銆?"
	case strings.Contains(message, "tls") || strings.Contains(message, "certificate"):
		return "tls", "HTTPS 鎻℃墜澶辫触銆傚彲鑳芥槸浠ｇ悊璇佷功銆佺郴缁熻瘉涔︽垨鐩爣绔?TLS 绛栫暐闂銆?"
	default:
		return "network", "缃戠粶璇锋眰澶辫触銆傝缁撳悎 direct_fetch 鍜?jina_fallback 涓や釜闃舵鍒ゆ柇鏄洰鏍囩珯闄愬埗杩樻槸鏈満缃戠粶闂銆?"
	}
}

func httpStatusHint(status int) string {
	switch status {
	case http.StatusUnauthorized, http.StatusForbidden:
		return "鐩爣绔欐嫆缁濇湇鍔＄鎶撳彇銆傚彲浠ュ皾璇曢厤缃唬鐞嗭紝鎴栨墜鍔ㄧ矘璐存鏂囥€?"
	case http.StatusNotFound:
		return "鐩爣閾炬帴杩斿洖 404銆傝纭 URL 娌℃湁杩囨湡鎴栨嫾鍐欓敊璇€?"
	case http.StatusTooManyRequests:
		return "鐩爣绔欓檺娴併€傜◢鍚庨噸璇曪紝鎴栨崲浠ｇ悊鍑哄彛銆?"
	default:
		if status >= 500 {
			return "鐩爣绔欐湇鍔＄杩斿洖閿欒锛岄€氬父涓嶆槸鏈」鐩唬鐮侀棶棰樸€?"
		}
		return "鐩爣绔欒繑鍥為潪鎴愬姛鐘舵€佺爜銆傝鏌ョ湅鍏蜂綋 HTTP 鐘舵€佸拰闃舵銆?"
	}
}

func jinaURL(sourceURL string) string {
	parsed, err := url.Parse(sourceURL)
	if err != nil || parsed.Host == "" {
		return ""
	}
	fallback := "https://r.jina.ai/http://" + parsed.Host + parsed.Path
	if parsed.RawQuery != "" {
		fallback += "?" + parsed.RawQuery
	}
	return fallback
}

func firstMatch(text string, pattern string) string {
	match := regexp.MustCompile(pattern).FindStringSubmatch(text)
	if len(match) < 2 {
		return ""
	}
	return match[1]
}

func matchMeta(rawHTML string, name string) string {
	quoted := regexp.QuoteMeta(name)
	patterns := []string{
		`(?is)<meta[^>]+(?:property|name)=["']` + quoted + `["'][^>]+content=["']([^"']+)["'][^>]*>`,
		`(?is)<meta[^>]+content=["']([^"']+)["'][^>]+(?:property|name)=["']` + quoted + `["'][^>]*>`,
	}
	for _, pattern := range patterns {
		if value := firstMatch(rawHTML, pattern); value != "" {
			return html.UnescapeString(strings.TrimSpace(value))
		}
	}
	return ""
}

func collectImageURLs(rawHTML string, base string) []string {
	candidates := []string{
		matchMeta(rawHTML, "og:image"),
		matchMeta(rawHTML, "twitter:image"),
		firstMatch(rawHTML, `(?is)<link[^>]+rel=["'][^"']*image_src[^"']*["'][^>]+href=["']([^"']+)["'][^>]*>`),
		firstMatch(rawHTML, `(?is)<link[^>]+href=["']([^"']+)["'][^>]+rel=["'][^"']*image_src[^"']*["'][^>]*>`),
	}
	for _, match := range regexp.MustCompile(`(?is)<img[^>]+(?:src|data-src)=["']([^"']+)["'][^>]*>`).FindAllStringSubmatch(rawHTML, -1) {
		if len(candidates) >= 8 {
			break
		}
		candidates = append(candidates, match[1])
	}

	seen := map[string]bool{}
	imageURLs := []string{}
	for _, value := range candidates {
		resolved := resolveURL(strings.TrimSpace(value), base)
		if resolved == "" || seen[resolved] {
			continue
		}
		seen[resolved] = true
		imageURLs = append(imageURLs, resolved)
		if len(imageURLs) >= 5 {
			break
		}
	}
	return imageURLs
}

func stripHTML(rawHTML string) string {
	withoutScripts := regexp.MustCompile(`(?is)<script.*?</script>`).ReplaceAllString(rawHTML, " ")
	withoutStyles := regexp.MustCompile(`(?is)<style.*?</style>`).ReplaceAllString(withoutScripts, " ")
	withoutTags := regexp.MustCompile(`(?is)<[^>]+>`).ReplaceAllString(withoutStyles, " ")
	return strings.TrimSpace(regexp.MustCompile(`\s+`).ReplaceAllString(html.UnescapeString(withoutTags), " "))
}

func resolveURL(value string, base string) string {
	if strings.TrimSpace(value) == "" {
		return ""
	}
	parsed, err := url.Parse(value)
	if err != nil {
		return value
	}
	baseURL, err := url.Parse(base)
	if err != nil {
		return value
	}
	return baseURL.ResolveReference(parsed).String()
}
