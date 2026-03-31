package main

import (
	"bufio"
	"encoding/csv"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"
)

// Result represents the outcome of checking a single URL
type Result struct {
	URL        string        `json:"url"`
	Status     string        `json:"status"`     // "UP" or "DOWN"
	StatusCode int           `json:"statusCode"` // HTTP status code, 0 if unreachable
	Duration   time.Duration `json:"duration"`   // Response time
	Error      string        `json:"error,omitempty"`
}

// Checker performs concurrent URL health checks
type Checker struct {
	timeout     time.Duration
	retries     int
	concurrency int
	client      *http.Client
}

// NewChecker creates a new Checker with specified settings
func NewChecker(timeout time.Duration, retries, concurrency int) *Checker {
	return &Checker{
		timeout:     timeout,
		retries:     retries,
		concurrency: concurrency,
		client: &http.Client{
			Timeout: timeout,
			CheckRedirect: func(req *http.Request, via []*http.Request) error {
				return nil // Allow up to 10 redirects (default)
			},
		},
	}
}

// CheckURL performs a single URL check with retries
func (c *Checker) CheckURL(url string) Result {
	start := time.Now()

	var resp *http.Response
	var err error

	for attempt := 0; attempt <= c.retries; attempt++ {
		if attempt > 0 {
			// Exponential backoff: 1s, 2s, 4s...
			backoff := time.Duration(1<<uint(attempt-1)) * time.Second
			time.Sleep(backoff)
		}

		resp, err = c.client.Get(url)
		if err == nil {
			break
		}
	}

	duration := time.Since(start)

	if err != nil {
		return Result{
			URL:        url,
			Status:     "DOWN",
			StatusCode: 0,
			Duration:   duration,
			Error:      err.Error(),
		}
	}
	defer resp.Body.Close()

	status := "UP"
	if resp.StatusCode >= 400 {
		status = "DOWN"
	}

	return Result{
		URL:        url,
		Status:     status,
		StatusCode: resp.StatusCode,
		Duration:   duration,
	}
}

// CheckAll checks multiple URLs concurrently using a worker pool
func (c *Checker) CheckAll(urls []string) []Result {
	results := make([]Result, len(urls))
	var wg sync.WaitGroup

	// Create work channel
	work := make(chan struct {
		index int
		url   string
	}, len(urls))

	// Start workers
	for i := 0; i < c.concurrency; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for job := range work {
				results[job.index] = c.CheckURL(job.url)
			}
		}()
	}

	// Send work to workers
	for i, url := range urls {
		work <- struct {
			index int
			url   string
		}{i, url}
	}
	close(work)

	// Wait for all workers to finish
	wg.Wait()
	return results
}

// printTable prints results in a formatted table
func printTable(results []Result) {
	fmt.Println("\n+----------------------------------------+--------+----------+--------+")
	fmt.Printf("| %-38s | %-6s | %-8s | %-6s |\n", "URL", "STATUS", "CODE", "TIME")
	fmt.Println("+----------------------------------------+--------+----------+--------+")

	upCount := 0
	for _, r := range results {
		status := r.Status
		statusCode := fmt.Sprintf("%d", r.StatusCode)
		if r.StatusCode == 0 {
			statusCode = "N/A"
		}
		timeStr := fmt.Sprintf("%v", r.Duration.Round(time.Millisecond))

		fmt.Printf("| %-38s | %-6s | %-8s | %-6s |\n",
			truncate(r.URL, 38), status, statusCode, timeStr)

		if r.Status == "UP" {
			upCount++
		}
	}
	fmt.Println("+----------------------------------------+--------+----------+--------+")
	fmt.Printf("\nSummary: %d/%d endpoints healthy\n", upCount, len(results))

	// Print errors if any
	errorCount := 0
	for _, r := range results {
		if r.Error != "" {
			if errorCount == 0 {
				fmt.Println("\nErrors:")
			}
			fmt.Printf("  - %s: %s\n", r.URL, r.Error)
			errorCount++
		}
	}
}

// exportJSON exports results to JSON file
func exportJSON(results []Result, filename string) error {
	file, err := os.Create(filename)
	if err != nil {
		return err
	}
	defer file.Close()

	encoder := json.NewEncoder(file)
	encoder.SetIndent("", "  ")
	return encoder.Encode(results)
}

// exportCSV exports results to CSV file
func exportCSV(results []Result, filename string) error {
	file, err := os.Create(filename)
	if err != nil {
		return err
	}
	defer file.Close()

	writer := csv.NewWriter(file)
	defer writer.Flush()

	// Write header
	if err := writer.Write([]string{"URL", "Status", "StatusCode", "Duration", "Error"}); err != nil {
		return err
	}

	// Write data
	for _, r := range results {
		row := []string{
			r.URL,
			r.Status,
			fmt.Sprintf("%d", r.StatusCode),
			r.Duration.String(),
			r.Error,
		}
		if err := writer.Write(row); err != nil {
			return err
		}
	}
	return nil
}

// truncate shortens a string to maxLen characters
func truncate(s string, maxLen int) string {
	if len(s) <= maxLen {
		return s
	}
	return s[:maxLen-3] + "..."
}

// readURLsFromFile reads URLs from a file, one per line
func readURLsFromFile(filename string) ([]string, error) {
	file, err := os.Open(filename)
	if err != nil {
		return nil, err
	}
	defer file.Close()

	var urls []string
	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		line := scanner.Text()
		if line != "" && !strings.HasPrefix(line, "#") {
			urls = append(urls, strings.TrimSpace(line))
		}
	}
	return urls, scanner.Err()
}

func main() {
	// Parse command line flags
	urlsFile := flag.String("file", "", "File containing URLs to check (one per line)")
	urlsList := flag.String("urls", "", "Comma-separated list of URLs to check")
	concurrency := flag.Int("concurrency", 10, "Number of concurrent checks")
	timeoutSec := flag.Int("timeout", 5, "Timeout in seconds per request")
	retries := flag.Int("retries", 2, "Number of retries for failed requests")
	outputJSON := flag.String("json", "", "Export results to JSON file")
	outputCSV := flag.String("csv", "", "Export results to CSV file")
	help := flag.Bool("help", false, "Show help message")

	flag.Parse()

	if *help || (*urlsFile == "" && *urlsList == "") {
		fmt.Println("ConcURL - Concurrent URL Health Checker")
		fmt.Println("\nUsage:")
		fmt.Println("  concurl -file urls.txt [options]")
		fmt.Println("  concurl -urls \"https://example.com,https://google.com\" [options]")
		fmt.Println("\nOptions:")
		flag.PrintDefaults()
		fmt.Println("\nExamples:")
		fmt.Println("  concurl -file urls.txt -concurrency 20 -timeout 3")
		fmt.Println("  concurl -urls \"https://snyk.io,https://github.com\" -json results.json")
		os.Exit(0)
	}

	// Collect URLs
	var urls []string
	var err error

	if *urlsFile != "" {
		urls, err = readURLsFromFile(*urlsFile)
		if err != nil {
			fmt.Fprintf(os.Stderr, "Error reading file: %v\n", err)
			os.Exit(1)
		}
	} else if *urlsList != "" {
		urls = strings.Split(*urlsList, ",")
		for i, u := range urls {
			urls[i] = strings.TrimSpace(u)
		}
	}

	if len(urls) == 0 {
		fmt.Fprintln(os.Stderr, "No URLs provided")
		os.Exit(1)
	}

	// Setup signal handling for graceful shutdown
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	// Create checker
	checker := NewChecker(
		time.Duration(*timeoutSec)*time.Second,
		*retries,
		*concurrency,
	)

	fmt.Printf("Checking %d URLs with concurrency %d...\n", len(urls), *concurrency)

	// Run checks in a goroutine so we can handle signals
	resultsChan := make(chan []Result)
	go func() {
		resultsChan <- checker.CheckAll(urls)
	}()

	// Wait for results or interrupt
	var results []Result
	select {
	case results = <-resultsChan:
		// Complete
	case <-sigChan:
		fmt.Println("\nInterrupted - shutting down gracefully...")
		os.Exit(1)
	}

	// Print results
	printTable(results)

	// Export if requested
	if *outputJSON != "" {
		if err := exportJSON(results, *outputJSON); err != nil {
			fmt.Fprintf(os.Stderr, "Error exporting JSON: %v\n", err)
		} else {
			fmt.Printf("\nResults exported to %s (JSON)\n", *outputJSON)
		}
	}

	if *outputCSV != "" {
		if err := exportCSV(results, *outputCSV); err != nil {
			fmt.Fprintf(os.Stderr, "Error exporting CSV: %v\n", err)
		} else {
			fmt.Printf("Results exported to %s (CSV)\n", *outputCSV)
		}
	}
}