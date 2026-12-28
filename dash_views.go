package korm

import (
	"context"
	"fmt"
	"io"
	"mime/multipart"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
	"unicode"

	"github.com/kamalshkeir/kmap"
	"github.com/kamalshkeir/ksmux"
	"github.com/kamalshkeir/lg"
)

var TruncatePer = 50

var termsessions = kmap.New[string, string]()

type logsViewData struct {
	Metrics SystemMetrics
	Parsed  []LogEntry
}

var LogsView = func(c *ksmux.Context) {
	d := &logsViewData{
		Metrics: GetSystemMetrics(),
	}
	parsed := make([]LogEntry, 0)
	if v := lg.GetLogs(); v != nil {
		for _, vv := range reverseSlice(v.Slice) {
			parsed = append(parsed, parseLogString(vv))
		}
	}
	d.Parsed = parsed
	c.Html("admin/admin_logs.html", d)
}

type dashViewData struct {
	WithRequestCounter bool
	Stats              []StatsFunc
	Requests           uint64
	Tables             []TableCard
	Relations          map[string][]TableRelation
}

var DashView = func(c *ksmux.Context) {
	ddd := &dashViewData{
		WithRequestCounter: withRequestCounter,
		Stats:              GetStats(),
	}
	if withRequestCounter {
		ddd.Requests = GetTotalRequests()
	}

	entities := schemaEntities(defaultDB)
	relations := buildTableRelations(entities)
	ddd.Tables = buildTableCards(tableSummaries(defaultDB, entities), relations)
	ddd.Relations = relations

	c.Html("admin/admin_index.html", ddd)
}

var RestartView = func(c *ksmux.Context) {
	if serverBus != nil {
		lg.CheckError(serverBus.App().Restart())
	}
}

var TracingGetView = func(c *ksmux.Context) {
	c.Html("admin/admin_tracing.html", nil)
}

var TerminalGetView = func(c *ksmux.Context) {
	c.Html("admin/admin_terminal.html", nil)
}

type KanbanViewData struct {
	Board Board
	Tasks []Task
}

var KanbanView = func(c *ksmux.Context) {
	id := c.Param("id")
	idInt, err := strconv.Atoi(id)
	if err != nil {
		c.Status(404).Text("Board not found")
		return
	}
	board, err := Model[Board]().NoCache().Where("id = ?", idInt).One()
	if err != nil {
		c.Status(404).Text("Board not found")
		return
	}

	tasks, _ := Model[Task]().NoCache().Where("board_id = ?", idInt).OrderBy("position").All()

	c.Html("admin/admin_kanban.html", &KanbanViewData{
		Board: board,
		Tasks: tasks,
	})
}

type kanbanListViewData struct {
	Boards []Board
}

var KanbanListView = func(c *ksmux.Context) {
	boards, _ := Model[Board]().NoCache().All()
	c.Html("admin/admin_kanban_list.html", &kanbanListViewData{
		Boards: boards,
	})
}

var KanbanBoardCreate = func(c *ksmux.Context) {
	var payload struct {
		Name        string `json:"name"`
		Description string `json:"description"`
	}
	if err := c.BodyStruct(&payload); err != nil {
		c.Error("Invalid request body")
		return
	}

	if payload.Name == "" {
		c.Error("Name is required")
		return
	}

	board := Board{
		Name:        payload.Name,
		Description: payload.Description,
		UpdatedAt:   time.Now(),
	}

	if _, err := Model[Board]().Insert(&board); err != nil {
		c.Status(500).Error("Could not create board")
		return
	}

	c.Json(kanbanBoardResp{Success: true, Board: board})
}

type kanbanBoardResp struct {
	Success bool  `json:"success"`
	Board   Board `json:"board"`
}

type kanbanTaskResp struct {
	Success bool `json:"success"`
	Task    Task `json:"task"`
}

type terminalResp struct {
	Type      string `json:"type"`
	Content   string `json:"content"`
	Directory string `json:"directory,omitempty"`
}

type terminalSuggestionsResp struct {
	Suggestions []string `json:"suggestions"`
}

type queryExecErrorResp struct {
	Success    bool    `json:"success"`
	Error      string  `json:"error"`
	DurationMs float64 `json:"durationMs"`
	Query      string  `json:"query"`
}

type queryExecRowsResp struct {
	Success    bool             `json:"success"`
	Columns    []string         `json:"columns"`
	Rows       []map[string]any `json:"rows"`
	Count      int              `json:"count"`
	DurationMs float64          `json:"durationMs"`
	Query      string           `json:"query"`
	Dialect    string           `json:"dialect"`
	Database   string           `json:"database"`
}

type queryExecMutationResp struct {
	Success    bool    `json:"success"`
	Affected   int64   `json:"affected"`
	DurationMs float64 `json:"durationMs"`
	IsMutation bool    `json:"isMutation"`
	Query      string  `json:"query"`
	Dialect    string  `json:"dialect"`
	Database   string  `json:"database"`
}

type queryCodeGenResp struct {
	Success bool   `json:"success"`
	GoCode  string `json:"go_code"`
}

var KanbanBoardDelete = func(c *ksmux.Context) {
	var payload struct {
		Id int `json:"id"`
	}
	if err := c.BodyStruct(&payload); err != nil {
		c.Status(400).Error("Invalid request body")
		return
	}

	if _, err := Model[Board]().Where("id = ?", payload.Id).Delete(); err != nil {
		c.Status(500).Error("Could not delete board")
		return
	}

	c.Json(jsonSuccessBoolResp{Success: true})
}

var KanbanTaskCreate = func(c *ksmux.Context) {
	var payload struct {
		BoardId     int    `json:"board_id"`
		Title       string `json:"title"`
		Description string `json:"description"`
		Status      string `json:"status"`
		Priority    string `json:"priority"`
	}
	if err := c.BodyStruct(&payload); err != nil {
		c.Status(400).Error("Invalid request body")
		return
	}

	if payload.Title == "" {
		c.Status(400).Error("Title is required")
		return
	}

	// Default priority if empty
	if payload.Priority == "" {
		payload.Priority = "medium"
	}

	task := Task{
		BoardId:     payload.BoardId,
		Title:       payload.Title,
		Description: payload.Description,
		Status:      payload.Status,
		Priority:    payload.Priority,
		Position:    0,
	}

	if _, err := Model[Task]().Insert(&task); err != nil {
		c.Status(500).Error("Could not create task")
		return
	}

	c.Json(kanbanTaskResp{Success: true, Task: task})
}

var KanbanTaskDelete = func(c *ksmux.Context) {
	var payload struct {
		Id int `json:"id"`
	}
	if err := c.BodyStruct(&payload); err != nil {
		c.Status(400).Error("Invalid request body")
		return
	}

	if _, err := Model[Task]().Where("id = ?", payload.Id).Delete(); err != nil {
		c.Status(500).Error("Could not delete task")
		return
	}

	c.Json(jsonSuccessBoolResp{Success: true})
}

var KanbanTaskMove = func(c *ksmux.Context) {
	var payload struct {
		TaskIds []int  `json:"task_ids"`
		Status  string `json:"status"`
	}
	if err := c.BodyStruct(&payload); err != nil {
		c.Status(400).Error("Invalid request body")
		return
	}

	for i, id := range payload.TaskIds {
		_, err := Model[Task]().Where("id = ?", id).SetM(map[string]any{
			"status":   payload.Status,
			"position": i,
		})
		if err != nil {
			c.Status(500).Error("Could not update task position")
			return
		}
	}

	c.Json(jsonSuccessBoolResp{Success: true})
}

// WebSocket endpoint for terminal
var TerminalExecute = func(c *ksmux.Context) {
	var req struct {
		Command string `json:"command"`
		Session string `json:"session"`
	}
	if err := c.BodyStruct(&req); err != nil {
		c.Json(terminalResp{Type: "error", Content: err.Error()})
		return
	}

	currentDir, _ := termsessions.Get(req.Session)
	if currentDir == "" {
		currentDir, _ = os.Getwd()
	}

	output, newDir := executeCommand(req.Command, currentDir)

	// Always update the session with the new directory
	termsessions.Set(req.Session, newDir)
	lg.Debug("Updated session directory:", newDir) // Debug log

	c.Json(terminalResp{
		Type:      "output",
		Content:   output,
		Directory: newDir,
	})
}

var GetTraces = func(c *ksmux.Context) {
	dbtraces := GetDBTraces()
	if len(dbtraces) > 0 {
		for _, t := range dbtraces {
			sp, _ := ksmux.StartSpan(context.Background(), t.Query)
			sp.SetTag("query", t.Query)
			sp.SetTag("args", fmt.Sprint(t.Args))
			if t.Database != "" {
				sp.SetTag("database", t.Database)
			}
			sp.SetTag("duration", t.Duration.String())
			sp.SetDuration(t.Duration)
			sp.SetError(t.Error)
			sp.End()
		}
		ClearDBTraces()
	}

	traces := ksmux.GetTraces()
	traceList := make([]map[string]interface{}, 0)
	for traceID, spans := range traces {
		spanList := make([]map[string]interface{}, 0)
		for _, span := range spans {
			errorMsg := ""
			if span.Error() != nil {
				errorMsg = span.Error().Error()
			}
			spanList = append(spanList, map[string]interface{}{
				"id":         span.SpanID(),
				"parentID":   span.ParentID(),
				"name":       span.Name(),
				"startTime":  span.StartTime(),
				"endTime":    span.EndTime(),
				"duration":   span.Duration().String(),
				"tags":       span.Tags(),
				"statusCode": span.StatusCode(),
				"error":      errorMsg,
			})
		}
		traceList = append(traceList, map[string]interface{}{
			"traceID": traceID,
			"spans":   spanList,
		})
	}
	c.Json(traceList)
}

var ClearTraces = func(c *ksmux.Context) {
	ksmux.ClearTraces()
	c.Success("traces cleared")
}

var GetMetricsView = func(c *ksmux.Context) {
	metrics := GetSystemMetrics()
	c.Json(metrics)
}

var GetLogsView = func(c *ksmux.Context) {
	parsed := make([]LogEntry, 0)
	if v := lg.GetLogs(); v != nil {
		for _, vv := range reverseSlice(v.Slice) {
			parsed = append(parsed, parseLogString(vv))
		}
	}
	c.Json(parsed)
}

var ManifestView = func(c *ksmux.Context) {
	if embededDashboard {
		f, err := staticAndTemplatesFS[0].ReadFile(staticDir + "/manifest.json")
		if err != nil {
			lg.ErrorC("cannot embed manifest.json", "err", err)
			return
		}
		c.ServeEmbededFile("application/json; charset=utf-8", f)
	} else {
		c.ServeFile("application/json; charset=utf-8", staticDir+"/manifest.json")
	}
}

var ServiceWorkerView = func(c *ksmux.Context) {
	if embededDashboard {
		f, err := staticAndTemplatesFS[0].ReadFile(staticDir + "/sw.js")
		if err != nil {
			lg.ErrorC("cannot embed sw.js", "err", err)
			return
		}
		c.ServeEmbededFile("application/javascript; charset=utf-8", f)
	} else {
		c.ServeFile("application/javascript; charset=utf-8", staticDir+"/sw.js")
	}
}

var RobotsTxtView = func(c *ksmux.Context) {
	c.ServeFile("text/plain; charset=utf-8", "."+staticUrl+"/robots.txt")
}

var OfflineView = func(c *ksmux.Context) {
	c.Text("<h1>YOUR ARE OFFLINE, check connection</h1>")
}

// GLOBE
func HandlerAdminGlobeExplorerHtml(c *ksmux.Context) {
	c.Html("admin/admin_globe_explorer.html", nil)
}

func statsNbRecords() string {
	allTables := GetAllTables(defaultDB)
	q := []string{}
	for _, t := range allTables {
		q = append(q, "SELECT '"+t+"' AS table_name,COUNT(*) AS count FROM "+t)
	}
	query := strings.Join(q, ` UNION ALL `)

	results, err := Select[tableResult]().Query(query)
	if lg.CheckError(err) {
		return "0"
	}
	count := 0
	for _, r := range results {
		count += r.Count
	}
	return strconv.Itoa(count)
}

func statsDbSize() string {
	size, err := GetDatabaseSize(defaultDB)
	if err != nil {
		lg.Error(err)
		size = "0 MB"
	}
	return size
}

type LogEntry struct {
	Type  string
	At    string
	Extra string
}

// Global atomic counter for requests
var totalRequests uint64

// GetTotalRequests returns the current total requests count
func GetTotalRequests() uint64 {
	return atomic.LoadUint64(&totalRequests)
}

func parseLogString(logStr string) LogEntry {
	// Handle empty string case
	if logStr == "" {
		return LogEntry{}
	}

	// Split the time from the end
	parts := strings.Split(logStr, "time=")
	timeStr := ""
	mainPart := logStr

	if len(parts) > 1 {
		timeStr = strings.TrimSpace(parts[1])
		mainPart = strings.TrimSpace(parts[0])
	}

	// Get the log type (ERRO, INFO, etc)
	logType := ""
	if len(mainPart) >= 4 {
		logType = strings.TrimSpace(mainPart[:4])
		mainPart = mainPart[4:]
	}

	// Clean up the type
	switch logType {
	case "ERRO":
		logType = "ERROR"
	case "INFO":
		logType = "INFO"
	case "WARN":
		logType = "WARNING"
	case "DEBU":
		logType = "DEBUG"
	case "FATA":
		logType = "FATAL"
	default:
		logType = "N/A"
	}

	return LogEntry{
		Type:  logType,
		At:    timeStr,
		Extra: strings.TrimSpace(mainPart),
	}
}

func reverseSlice[T any](slice []T) []T {
	new := make([]T, 0, len(slice))
	for i := len(slice) - 1; i >= 0; i-- {
		new = append(new, slice[i])
	}
	return new
}

// GetDatabaseSize returns the size of the database in GB or MB
func GetDatabaseSize(dbName string) (string, error) {
	db := databases[0] // default db
	for _, d := range databases {
		if d.Name == dbName {
			db = d
			break
		}
	}

	var size float64
	var err error

	switch db.Dialect {
	case "sqlite", "sqlite3":
		// For SQLite, get the file size
		info, err := os.Stat(dbName + ".sqlite3")
		if err != nil {
			return "0 MB", fmt.Errorf("error getting sqlite db size: %v", err)
		}
		size = float64(info.Size())

	case "postgres", "postgresql":
		// For PostgreSQL, query the pg_database_size function
		var sizeBytes int64
		query := `SELECT pg_database_size($1)`

		err = GetConnection().QueryRow(query, db.Name).Scan(&sizeBytes)
		if err != nil {
			return "0 MB", fmt.Errorf("error getting postgres db size: %v", err)
		}
		size = float64(sizeBytes)

	case "mysql", "mariadb":
		// For MySQL/MariaDB, query information_schema
		var sizeBytes int64
		query := `
			SELECT SUM(data_length + index_length) 
			FROM information_schema.TABLES 
			WHERE table_schema = ?`
		err = GetConnection().QueryRow(query, db.Name).Scan(&sizeBytes)
		if err != nil {
			return "0 MB", fmt.Errorf("error getting mysql db size: %v", err)
		}
		size = float64(sizeBytes)

	default:
		return "0 MB", fmt.Errorf("unsupported database dialect: %s", db.Dialect)
	}

	// Convert bytes to GB (1 GB = 1024^3 bytes)
	sizeGB := size / (1024 * 1024 * 1024)

	// If size is less than 1 GB, convert to MB
	if sizeGB < 1 {
		sizeMB := size / (1024 * 1024)
		return fmt.Sprintf("%.2f MB", sizeMB), nil
	}

	return fmt.Sprintf("%.2f GB", sizeGB), nil
}

func uploadMultipartFile(file multipart.File, filename string, outPath string, acceptedFormats ...string) (string, error) {
	//create destination file making sure the path is writeable.
	if outPath == "" {
		outPath = mediaDir + "/uploads/"
	} else {
		if !strings.HasSuffix(outPath, "/") {
			outPath += "/"
		}
	}
	err := os.MkdirAll(outPath, 0770)
	if err != nil {
		return "", err
	}

	l := []string{"jpg", "jpeg", "png", "json"}
	if len(acceptedFormats) > 0 {
		l = acceptedFormats
	}

	if strings.ContainsAny(filename, strings.Join(l, "")) {
		dst, err := os.Create(outPath + filename)
		if err != nil {
			return "", err
		}
		defer dst.Close()

		//copy the uploaded file to the destination file
		if _, err := io.Copy(dst, file); err != nil {
			return "", err
		} else {
			url := "/" + outPath + filename
			return url, nil
		}
	} else {
		return "", fmt.Errorf("not in allowed extensions 'jpg','jpeg','png','json' : %v", l)
	}
}

// TERMINAL

func executeCommand(command, currentDir string) (output, newDir string) {
	parts := strings.Fields(command)
	if len(parts) == 0 {
		return "", currentDir
	}

	// Check if command is allowed
	if !terminalAllowedCommands[parts[0]] {
		return fmt.Sprintf("Command '%s' not allowed. Use only: %v\n",
			parts[0], getAllowedCommands()), currentDir
	}

	// Handle built-in cd command since it affects the terminal's working directory
	switch parts[0] {
	case "touch":
		if len(parts) < 2 {
			return "Error: missing file name\n", currentDir
		}
		fileName := parts[1]
		filePath := filepath.Join(currentDir, fileName)
		// check if file exists
		if _, err := os.Stat(filePath); err == nil {
			return fmt.Sprintf("File '%s' already exists\n", fileName), currentDir
		}
		_, err := os.Create(filePath)
		if err != nil {
			return fmt.Sprintf("Error creating file: %s\n", err), currentDir
		}
		return fmt.Sprintf("File '%s' created at '%s'\n", fileName, filePath), currentDir
	case "ls", "dir":
		// Default to current directory if no argument provided
		targetDir := currentDir

		// If argument provided, resolve the path
		if len(parts) > 1 {
			// Handle relative or absolute path
			if filepath.IsAbs(parts[1]) {
				targetDir = parts[1]
			} else {
				targetDir = filepath.Join(currentDir, parts[1])
			}
		}

		// Clean up path and check if directory exists
		targetDir = filepath.Clean(targetDir)
		if fi, err := os.Stat(targetDir); err != nil || !fi.IsDir() {
			return fmt.Sprintf("Error: cannot access '%s': No such directory\n", parts[1]), currentDir
		}

		files, err := os.ReadDir(targetDir)
		if err != nil {
			return fmt.Sprintf("Error reading directory: %s\n", err), currentDir
		}

		var output strings.Builder
		for _, file := range files {
			info, err := file.Info()
			if err != nil {
				continue
			}
			prefix := "F"
			if file.IsDir() {
				prefix = "D"
			}
			size := fmt.Sprintf("%8d", info.Size())
			name := file.Name()
			output.WriteString(fmt.Sprintf("[%s] %s %s\n", prefix, size, name))
		}
		return output.String(), currentDir
	case "cd":
		if len(parts) < 2 {
			// cd without args goes to home directory
			home, err := os.UserHomeDir()
			if err != nil {
				return "Error getting home directory: " + err.Error() + "\n", currentDir
			}
			return home, home
		}
		newDir := parts[1]
		if !filepath.IsAbs(newDir) {
			newDir = filepath.Join(currentDir, newDir)
		}
		if fi, err := os.Stat(newDir); err == nil && fi.IsDir() {
			return newDir, newDir
		}
		return "Error: Not a directory\n", currentDir
	case "clear", "cls":
		return "CLEAR", currentDir
	case "pwd":
		return currentDir + "\n", currentDir
	case "vim", "vi", "nano", "nvim":
		return fmt.Sprintf("Interactive editors like %s are not supported in web terminal\n", parts[0]), currentDir
	case "tail":
		if len(parts) < 2 {
			return "Error: missing file name\n", currentDir
		}
		fileName := parts[1]
		filePath := filepath.Join(currentDir, fileName)

		// Default settings
		numLines := 10
		follow := false

		// Parse flags
		for i := 2; i < len(parts); i++ {
			switch parts[i] {
			case "-n":
				if i+1 < len(parts) {
					if n, err := strconv.Atoi(parts[i+1]); err == nil {
						numLines = n
						i++
					}
				}
			case "-f":
				follow = true
			}
		}

		if follow {
			return "tail -f not supported in web terminal (requires WebSocket)\n", currentDir
		}

		// Check file exists
		if _, err := os.Stat(filePath); err != nil {
			return fmt.Sprintf("Error: file '%s' does not exist\n", fileName), currentDir
		}

		// Read file
		content, err := os.ReadFile(filePath)
		if err != nil {
			return fmt.Sprintf("Error reading file: %s\n", err), currentDir
		}

		// Split into lines and get last N lines
		lines := strings.Split(string(content), "\n")
		start := len(lines) - numLines
		if start < 0 {
			start = 0
		}

		return strings.Join(lines[start:], "\n"), currentDir
	case "rmdir":
		if len(parts) < 2 {
			return "Error: missing directory name\n", currentDir
		}
		dirName := parts[1]
		dirPath := filepath.Join(currentDir, dirName)
		if _, err := os.Stat(dirPath); err != nil {
			return fmt.Sprintf("Error: directory '%s' does not exist\n", dirName), currentDir
		}
		if err := os.RemoveAll(dirPath); err != nil {
			return fmt.Sprintf("Error removing directory: %s\n", err), currentDir
		}
		return fmt.Sprintf("Directory '%s' removed\n", dirName), currentDir
	case "rm":
		if len(parts) < 2 {
			return "Error: missing file name\n", currentDir
		}
		fileName := parts[1]
		filePath := filepath.Join(currentDir, fileName)
		if _, err := os.Stat(filePath); err != nil {
			return fmt.Sprintf("Error: file '%s' does not exist\n", fileName), currentDir
		}
		if err := os.Remove(filePath); err != nil {
			return fmt.Sprintf("Error removing file: %s\n", err), currentDir
		}
		return fmt.Sprintf("File '%s' removed\n", fileName), currentDir
	case "cp":
		if len(parts) < 3 {
			return "Error: missing source and destination file names\n", currentDir
		}
		sourceFileName := parts[1]
		destinationFileName := parts[2]
		sourceFilePath := filepath.Join(currentDir, sourceFileName)
		destinationFilePath := filepath.Join(currentDir, destinationFileName)
		if stat, err := os.Stat(sourceFilePath); err != nil {
			return fmt.Sprintf("Error: file '%s' does not exist\n", sourceFileName), currentDir
		} else {
			if stat.IsDir() {
				if err := copyDir(sourceFilePath, destinationFilePath); err != nil {
					return fmt.Sprintf("Error copying directory: %s\n", err), currentDir
				}
				return fmt.Sprintf("Directory '%s' copied to '%s'\n", sourceFileName, destinationFileName), currentDir
			}
		}
		if err := copyFile(sourceFilePath, destinationFilePath); err != nil {
			return fmt.Sprintf("Error copying file: %s\n", err), currentDir
		}
		return fmt.Sprintf("File '%s' copied to '%s'\n", sourceFileName, destinationFileName), currentDir
	case "mv":
		if len(parts) < 3 {
			return "Error: missing source and destination file names\n", currentDir
		}
		sourceFileName := parts[1]
		destinationFileName := parts[2]
		sourceFilePath := filepath.Join(currentDir, sourceFileName)
		destinationFilePath := filepath.Join(currentDir, destinationFileName)
		if _, err := os.Stat(sourceFilePath); err != nil {
			return fmt.Sprintf("Error: file '%s' does not exist\n", sourceFileName), currentDir
		}
		if err := os.Rename(sourceFilePath, destinationFilePath); err != nil {
			return fmt.Sprintf("Error renaming file: %s\n", err), currentDir
		}
		return fmt.Sprintf("File '%s' renamed to '%s'\n", sourceFileName, destinationFileName), currentDir
	case "cat":
		if len(parts) < 2 {
			return "Error: missing file name\n", currentDir
		}
		fileName := parts[1]
		filePath := filepath.Join(currentDir, fileName)
		if _, err := os.Stat(filePath); err != nil {
			return fmt.Sprintf("Error: file '%s' does not exist\n", fileName), currentDir
		}
		content, err := os.ReadFile(filePath)
		if err != nil {
			return fmt.Sprintf("Error reading file: %s\n", err), currentDir
		}
		return string(content), currentDir
	case "echo":
		if len(parts) < 2 {
			return "Error: missing text to echo\n", currentDir
		}
		text := strings.Join(parts[1:], " ")
		return text + "\n", currentDir
	case "exit":
		return "EXIT", currentDir
	}

	// Rest of shell commands
	var cmd *exec.Cmd
	if runtime.GOOS == "windows" {
		cmd = exec.Command("cmd", "/c", command)
	} else {
		cmd = exec.Command("/bin/sh", "-c", command)
	}

	cmd.Dir = currentDir
	out, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Sprintf("Error: %s\n%s", err, string(out)), currentDir
	}
	return string(out), currentDir
}

func getAllowedCommands() []string {
	cmds := make([]string, 0, len(terminalAllowedCommands))
	for cmd := range terminalAllowedCommands {
		cmds = append(cmds, cmd)
	}
	sort.Strings(cmds)
	return cmds
}

var TerminalComplete = func(c *ksmux.Context) {
	input := c.Request.URL.Query().Get("input")
	session := c.Request.URL.Query().Get("session")

	currentDir, _ := termsessions.Get(session)
	if currentDir == "" {
		currentDir, _ = os.Getwd()
	}

	// Get the last word of the input (after any spaces)
	parts := strings.Fields(input)
	if len(parts) == 0 {
		c.Json(terminalSuggestionsResp{Suggestions: []string{}})
		return
	}

	lastWord := parts[len(parts)-1]
	targetDir := currentDir

	// Handle path completion
	if strings.Contains(lastWord, "/") {
		// Split the path into parts
		pathParts := strings.Split(lastWord, "/")
		// The last part is what we're trying to complete
		searchPattern := pathParts[len(pathParts)-1]
		// Everything before the last part is the directory to search in
		searchDir := strings.Join(pathParts[:len(pathParts)-1], "/")

		// Resolve the full path of the directory to search
		if filepath.IsAbs(searchDir) {
			targetDir = searchDir
		} else {
			targetDir = filepath.Join(currentDir, searchDir)
		}

		// Get all files in the target directory
		files, err := os.ReadDir(targetDir)
		if err != nil {
			lg.Error("Error reading directory:", err)
			c.Json(terminalSuggestionsResp{Suggestions: []string{}})
			return
		}

		// Find matches and build full paths
		suggestions := []string{}
		for _, file := range files {
			name := file.Name()
			if strings.HasPrefix(strings.ToLower(name), strings.ToLower(searchPattern)) {
				if file.IsDir() {
					name += "/"
				}
				// Reconstruct the full path suggestion
				suggestion := strings.Join([]string{searchDir, name}, "/")
				suggestions = append(suggestions, suggestion)
			}
		}

		c.Json(terminalSuggestionsResp{Suggestions: suggestions})
		return
	}

	// Handle non-path completion (first level)
	files, err := os.ReadDir(targetDir)
	if err != nil {
		lg.Error("Error reading directory:", err)
		c.Json(terminalSuggestionsResp{Suggestions: []string{}})
		return
	}

	suggestions := []string{}
	for _, file := range files {
		name := file.Name()
		if strings.HasPrefix(strings.ToLower(name), strings.ToLower(lastWord)) {
			if file.IsDir() {
				name += "/"
			}
			suggestions = append(suggestions, name)
		}
	}

	c.Json(terminalSuggestionsResp{Suggestions: suggestions})
}

func copyFile(src, dst string) error {
	sourceFile, err := os.Open(src)
	if err != nil {
		return err
	}
	defer sourceFile.Close()

	destFile, err := os.Create(dst)
	if err != nil {
		return err
	}
	defer destFile.Close()

	_, err = io.Copy(destFile, sourceFile)
	return err
}

func copyDir(src, dst string) error {
	err := os.MkdirAll(dst, os.ModePerm)
	if err != nil {
		return err
	}

	entries, err := os.ReadDir(src)
	if err != nil {
		return err
	}

	for _, entry := range entries {
		srcPath := filepath.Join(src, entry.Name())
		dstPath := filepath.Join(dst, entry.Name())

		if entry.IsDir() {
			if err = copyDir(srcPath, dstPath); err != nil {
				return err
			}
		} else {
			if err = copyFile(srcPath, dstPath); err != nil {
				return err
			}
		}
	}
	return nil
}

type queryStudioViewData struct {
	Databases []string
	DefaultDB string
}

var QueryStudioView = func(c *ksmux.Context) {
	dbs := make([]string, 0, len(databases))
	for _, db := range databases {
		dbs = append(dbs, db.Name)
	}
	if len(dbs) == 0 && defaultDB != "" {
		dbs = append(dbs, defaultDB)
	}

	c.Html("admin/admin_query.html", &queryStudioViewData{
		Databases: dbs,
		DefaultDB: defaultDB,
	})
}

var QueryExecutePOST = func(c *ksmux.Context) {
	body := c.BodyJson()
	if body == nil {
		c.Status(400).Json(jsonSuccessErrorResp{Success: false, Error: "empty JSON payload"})
		return
	}

	rawQuery, _ := body["query"].(string)
	q := strings.TrimSpace(rawQuery)
	if q == "" {
		c.Status(400).Json(jsonSuccessErrorResp{Success: false, Error: "SQL query cannot be empty"})
		return
	}

	dbName := defaultDB
	if v, ok := body["database"].(string); ok && v != "" {
		dbName = v
	}

	explain := false
	if v, ok := body["explain"].(bool); ok {
		explain = v
	}

	limit := 50
	if v, ok := body["limit"].(float64); ok {
		limit = int(v)
	} else if v, ok := body["limit"].(int); ok {
		limit = v
	}

	db, err := GetMemoryDatabase(dbName)
	if err != nil || db == nil {
		c.Status(404).Json(jsonSuccessErrorResp{Success: false, Error: "Database not found: " + dbName})
		return
	}

	qClean := strings.TrimSuffix(q, ";")

	if explain {
		upperCheck := strings.ToUpper(qClean)
		if !strings.HasPrefix(upperCheck, "EXPLAIN") {
			switch db.Dialect {
			case SQLITE, "":
				qClean = "EXPLAIN QUERY PLAN " + qClean
			default:
				qClean = "EXPLAIN " + qClean
			}
		}
	} else if limit > 0 {
		upperCheck := strings.ToUpper(qClean)
		if (strings.HasPrefix(upperCheck, "SELECT") || strings.HasPrefix(upperCheck, "WITH")) &&
			!strings.Contains(upperCheck, "LIMIT") {
			qClean = fmt.Sprintf("%s LIMIT %d", qClean, limit)
		}
	}

	start := time.Now()
	upper := strings.ToUpper(strings.TrimSpace(qClean))
	isReadOnly := strings.HasPrefix(upper, "SELECT") || strings.HasPrefix(upper, "WITH") ||
		strings.HasPrefix(upper, "EXPLAIN") || strings.HasPrefix(upper, "PRAGMA") || strings.HasPrefix(upper, "SHOW")

	if isReadOnly {
		rows, err := db.Conn.Query(qClean)
		duration := float64(time.Since(start).Microseconds()) / 1000.0
		if err != nil {
			c.Json(queryExecErrorResp{
				Success:    false,
				Error:      err.Error(),
				DurationMs: duration,
				Query:      qClean,
			})
			return
		}
		defer rows.Close()

		cols, err := rows.Columns()
		if err != nil {
			c.Json(queryExecErrorResp{
				Success:    false,
				Error:      err.Error(),
				DurationMs: duration,
				Query:      qClean,
			})
			return
		}

		resultRows := make([]map[string]any, 0)
		for rows.Next() {
			vals := make([]any, len(cols))
			valPtrs := make([]any, len(cols))
			for i := range vals {
				valPtrs[i] = &vals[i]
			}
			if err := rows.Scan(valPtrs...); err != nil {
				continue
			}
			rowMap := make(map[string]any, len(cols))
			for i, col := range cols {
				val := vals[i]
				if b, ok := val.([]byte); ok {
					val = string(b)
				}
				rowMap[col] = val
			}
			resultRows = append(resultRows, rowMap)
		}

		if err := rows.Err(); err != nil {
			c.Json(queryExecErrorResp{
				Success:    false,
				Error:      err.Error(),
				DurationMs: float64(time.Since(start).Microseconds()) / 1000.0,
				Query:      qClean,
			})
			return
		}

		duration = float64(time.Since(start).Microseconds()) / 1000.0
		c.Json(queryExecRowsResp{
			Success:    true,
			Columns:    cols,
			Rows:       resultRows,
			Count:      len(resultRows),
			DurationMs: duration,
			Query:      qClean,
			Dialect:    db.Dialect,
			Database:   db.Name,
		})
	} else {
		// DDL / DML query
		res, err := db.Conn.Exec(qClean)
		duration := float64(time.Since(start).Microseconds()) / 1000.0
		if err != nil {
			c.Json(queryExecErrorResp{
				Success:    false,
				Error:      err.Error(),
				DurationMs: duration,
				Query:      qClean,
			})
			return
		}
		affected, _ := res.RowsAffected()
		c.Json(queryExecMutationResp{
			Success:    true,
			Affected:   affected,
			DurationMs: duration,
			IsMutation: true,
			Query:      qClean,
			Dialect:    db.Dialect,
			Database:   db.Name,
		})
	}
}

var (
	fromTableRegex    = regexp.MustCompile(`(?i)\bFROM\s+([a-zA-Z0-9_]+)`)
	namedParamRegex   = regexp.MustCompile(`:([a-zA-Z_][a-zA-Z0-9_]*)`)
	posParamRegex     = regexp.MustCompile(`\?|\$[0-9]+`)
	copilotLimitRegex = regexp.MustCompile(`(?i)\bLIMIT\s+([0-9]+)`)
)

func toModelName(s string) string {
	res := toPascalCase(s)
	lower := strings.ToLower(res)
	if strings.HasSuffix(lower, "ies") && len(res) > 3 {
		return res[:len(res)-3] + "y"
	} else if strings.HasSuffix(lower, "sses") {
		return res[:len(res)-2]
	} else if strings.HasSuffix(lower, "s") && !strings.HasSuffix(lower, "ss") && !strings.HasSuffix(lower, "us") && !strings.HasSuffix(lower, "is") && len(res) > 3 {
		return res[:len(res)-1]
	}
	return res
}

func goTypeFromSQLType(sqlType string, colName string, isPk bool) string {
	if isPk {
		return "uint"
	}
	lower := strings.ToLower(sqlType)
	switch {
	case strings.Contains(lower, "int"):
		if strings.Contains(lower, "bool") {
			return "bool"
		}
		if strings.HasPrefix(strings.ToLower(colName), "is_") || strings.HasPrefix(strings.ToLower(colName), "has_") {
			return "bool"
		}
		return "int"
	case strings.Contains(lower, "bool"):
		return "bool"
	case strings.Contains(lower, "char"), strings.Contains(lower, "text"), strings.Contains(lower, "clob"):
		return "string"
	case strings.Contains(lower, "decimal"), strings.Contains(lower, "float"), strings.Contains(lower, "double"), strings.Contains(lower, "real"), strings.Contains(lower, "numeric"):
		return "float64"
	case strings.Contains(lower, "time"), strings.Contains(lower, "date"):
		return "time.Time"
	case strings.Contains(lower, "blob"), strings.Contains(lower, "bytea"):
		return "[]byte"
	default:
		return "any"
	}
}

// GenerateSelectorGoCode produces clean, type-safe Go code leveraging selector.go
func GenerateSelectorGoCode(sqlQuery string, dbName string) string {
	q := strings.TrimSpace(sqlQuery)
	if q == "" {
		q = "SELECT * FROM users LIMIT 10;"
	}

	tableName := "records"
	mFrom := fromTableRegex.FindStringSubmatch(q)
	if len(mFrom) > 1 {
		tableName = mFrom[1]
	}
	structName := toModelName(tableName)

	entities := schemaEntities(dbName)
	var matchedEntity *TableEntity
	for i := range entities {
		if strings.EqualFold(entities[i].Name, tableName) {
			matchedEntity = &entities[i]
			break
		}
	}

	isSingleRow := false
	if mLimit := copilotLimitRegex.FindStringSubmatch(q); len(mLimit) > 1 && mLimit[1] == "1" {
		isSingleRow = true
	}

	namedMatches := namedParamRegex.FindAllStringSubmatch(q, -1)
	uniqueParams := make([]string, 0)
	paramSeen := map[string]bool{}
	for _, match := range namedMatches {
		if len(match) > 1 && !paramSeen[match[1]] {
			paramSeen[match[1]] = true
			uniqueParams = append(uniqueParams, match[1])
		}
	}
	hasNamed := len(uniqueParams) > 0

	posMatches := posParamRegex.FindAllString(q, -1)
	hasPositional := len(posMatches) > 0

	var sb strings.Builder
	sb.WriteString("// Generated with KORM selector.go\n")
	sb.WriteString("package main\n\n")
	sb.WriteString("import (\n")
	sb.WriteString("\t\"fmt\"\n")
	sb.WriteString("\t\"github.com/kamalshkeir/korm\"\n")
	sb.WriteString("\t\"github.com/kamalshkeir/lg\"\n")
	sb.WriteString(")\n\n")

	if matchedEntity != nil && len(matchedEntity.Columns) > 0 {
		sb.WriteString(fmt.Sprintf("// %s model struct\ntype %s struct {\n", structName, structName))
		for _, col := range matchedEntity.Columns {
			fName := toModelName(col)
			if fName == "" {
				r := []rune(col)
				r[0] = unicode.ToUpper(r[0])
				fName = string(r)
			}
			isPk := col == matchedEntity.Pk
			goType := ""
			if t, ok := matchedEntity.ModelTypes[col]; ok && t != "" {
				goType = t
			} else if t, ok := matchedEntity.Types[col]; ok && t != "" {
				goType = goTypeFromSQLType(t, col, isPk)
			} else {
				goType = goTypeFromSQLType("text", col, isPk)
			}
			tag := ""
			if isPk {
				tag = ` ` + "`" + `korm:"pk"` + "`"
			}
			sb.WriteString(fmt.Sprintf("\t%-14s %-12s%s\n", fName, goType, tag))
		}
		sb.WriteString("}\n\n")
	}

	sb.WriteString("func main() {\n")

	if hasNamed {
		sb.WriteString("\t// Named parameters\n")
		sb.WriteString("\tparams := map[string]any{\n")
		for _, p := range uniqueParams {
			lower := strings.ToLower(p)
			val := `"sample_val"`
			if strings.Contains(lower, "id") || strings.Contains(lower, "limit") || strings.Contains(lower, "count") {
				val = "1"
			} else if strings.Contains(lower, "admin") || strings.Contains(lower, "active") || strings.Contains(lower, "status") {
				val = "true"
			} else if strings.Contains(lower, "email") {
				val = `"user@example.com"`
			}
			sb.WriteString(fmt.Sprintf("\t\t\"%s\": %s,\n", p, val))
		}
		sb.WriteString("\t}\n\n")
	} else if hasPositional {
		sb.WriteString("\t// Positional arguments\n")
		for i := range posMatches {
			sb.WriteString(fmt.Sprintf("\targ%d := 1\n", i+1))
		}
		sb.WriteString("\n")
	}

	cleanSQL := strings.ReplaceAll(q, "\n", " ")
	cleanSQL = strings.Join(strings.Fields(cleanSQL), " ")

	chain := ""
	if dbName != "" && dbName != defaultDB {
		chain = fmt.Sprintf("\n\t\t.Database(\"%s\")", dbName)
	}

	if isSingleRow {
		method := "One"
		argsCall := fmt.Sprintf("`%s`", cleanSQL)
		if hasNamed {
			method = "NamedOne"
			argsCall = fmt.Sprintf("`%s`, params", cleanSQL)
		} else if hasPositional {
			argsList := make([]string, len(posMatches))
			for i := range posMatches {
				argsList[i] = fmt.Sprintf("arg%d", i+1)
			}
			argsCall = fmt.Sprintf("`%s`, %s", cleanSQL, strings.Join(argsList, ", "))
		}
		sb.WriteString(fmt.Sprintf("\titem, err := korm.Select[%s]()%s.\n\t\t%s(%s)\n", structName, chain, method, argsCall))
		sb.WriteString("\tif err != nil {\n\t\tif err == korm.ErrNoData {\n\t\t\tfmt.Println(\"No record found\")\n\t\t\treturn\n\t\t}\n\t\tlg.Error(err)\n\t\treturn\n\t}\n")
		sb.WriteString("\tfmt.Println(item)\n}\n")
	} else {
		method := "Query"
		argsCall := fmt.Sprintf("`%s`", cleanSQL)
		if hasNamed {
			method = "Named"
			argsCall = fmt.Sprintf("`%s`, params", cleanSQL)
		} else if hasPositional {
			argsList := make([]string, len(posMatches))
			for i := range posMatches {
				argsList[i] = fmt.Sprintf("arg%d", i+1)
			}
			argsCall = fmt.Sprintf("`%s`, %s", cleanSQL, strings.Join(argsList, ", "))
		}
		sb.WriteString(fmt.Sprintf("\titems, err := korm.Select[%s]()%s.\n\t\t%s(%s)\n", structName, chain, method, argsCall))
		sb.WriteString("\tif err != nil {\n\t\tlg.Error(err)\n\t\treturn\n\t}\n")
		sb.WriteString(fmt.Sprintf("\tfmt.Printf(\"Retrieved %%d %s records\\n\", len(items))\n}\n", tableName))
	}

	return sb.String()
}

// QueryCodeGenPOST handles live Go code generation for typed SQL queries
var QueryCodeGenPOST = func(c *ksmux.Context) {
	body := c.BodyJson()
	if body == nil {
		c.Status(400).Json(jsonSuccessErrorResp{Success: false, Error: "empty JSON payload"})
		return
	}

	sqlQuery, _ := body["sql"].(string)
	dbName := defaultDB
	if v, ok := body["database"].(string); ok && v != "" {
		dbName = v
	}

	goCode := GenerateSelectorGoCode(sqlQuery, dbName)
	c.Json(queryCodeGenResp{
		Success: true,
		GoCode:  goCode,
	})
}
