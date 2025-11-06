package main

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"os"
	"sync"
	"time"
)

// Core domain model
type Message struct {
	message   string
	timestamp time.Time
}

func newMessage(msg string, ts time.Time) Message {
	return Message{message: msg, timestamp: ts}
}

func (m Message) format() string {
	return fmt.Sprintf("[%s]: %s", m.timestamp.Format(time.DateTime), m.message)
}

// Reader interface abstracts line-by-line reading
type Reader interface {
	readLines(ctx context.Context) (<-chan string, <-chan error)
}

// Decoder interface abstracts parsing logic
type Decoder interface {
	decode(line string) (Message, error)
}

// Processor interface abstracts processing logic (delays, transformations)
type Processor interface {
	process(ctx context.Context, msg Message) (string, error)
}

// Writer interface abstracts output operations
type Writer interface {
	writeLines(ctx context.Context, lines <-chan string) <-chan error
}

// Coordinator interface orchestrates the pipeline
type Coordinator interface {
	coordinate(ctx context.Context, cancel context.CancelFunc) error
}

// FileReader implements Reader for file-based input
type fileReader struct {
	filePath string
}

func newFileReader(path string) Reader {
	return &fileReader{filePath: path}
}

func (fr *fileReader) readLines(ctx context.Context) (<-chan string, <-chan error) {
	lineChan := make(chan string)
	errChan := make(chan error, 1)

	go func() {
		defer close(lineChan)
		defer close(errChan)

		file, err := os.Open(fr.filePath)
		if err != nil {
			errChan <- fmt.Errorf("failed to open file %s: %w", fr.filePath, err)
			return
		}
		defer file.Close()

		scanner := bufio.NewScanner(file)
		for scanner.Scan() {
			select {
			case <-ctx.Done():
				return
			case lineChan <- scanner.Text():
			}
		}

		if err := scanner.Err(); err != nil {
			errChan <- fmt.Errorf("error reading file %s: %w", fr.filePath, err)
		}
	}()

	return lineChan, errChan
}

// JSONDecoder implements Decoder for JSON messages
type jsonDecoder struct{}

func newJSONDecoder() Decoder {
	return &jsonDecoder{}
}

// using embedded struct inside decode to use json.Marshal
// this way Message remain immutable and 
// we can change impementation of parser if json format changes in the future 
func (jd *jsonDecoder) decode(line string) (Message, error) {
	var raw struct {
		Message   string    `json:"message"`
		Timestamp time.Time `json:"timestamp"`
	}

	if err := json.Unmarshal([]byte(line), &raw); err != nil {
		return Message{}, fmt.Errorf("failed to decode JSON: %w", err)
	}

	return newMessage(raw.Message, raw.Timestamp), nil
}

// DelayProcessor implements Processor with random delays
type delayProcessor struct {
	maxDelay time.Duration
	rng      *rand.Rand
	mu       sync.Mutex
}

func newDelayProcessor(maxDelay time.Duration) Processor {
	return &delayProcessor{
		maxDelay: maxDelay,
		rng:      rand.New(rand.NewSource(time.Now().UnixNano())),
	}
}

func (dp *delayProcessor) process(ctx context.Context, msg Message) (string, error) {
	dp.mu.Lock()
	delay := time.Duration(dp.rng.Intn(int(dp.maxDelay.Seconds())+1)) * time.Second
	dp.mu.Unlock()

	select {
	case <-ctx.Done():
		return "", ctx.Err()
	case <-time.After(delay):
		return msg.format(), nil
	}
}

// MultiWriter implements Writer that writes to both console and file
type multiWriter struct {
	filePath string
}

func newMultiWriter(path string) Writer {
	return &multiWriter{filePath: path}
}

func (mw *multiWriter) writeLines(ctx context.Context, lines <-chan string) <-chan error {
	errChan := make(chan error, 1)

	go func() {
		defer close(errChan)

		file, err := os.Create(mw.filePath)
		if err != nil {
			errChan <- fmt.Errorf("failed to create file %s: %w", mw.filePath, err)
			return
		}
		defer file.Close()

		writer := bufio.NewWriter(file)
		defer writer.Flush()

		for {
			select {
			case <-ctx.Done():
				return
			case line, ok := <-lines:
				if !ok {
					return
				}

				// Write to console
				fmt.Println(line)

				// Write to file
				if _, err := writer.WriteString(line + "\n"); err != nil {
					errChan <- fmt.Errorf("failed to write to file %s: %w", mw.filePath, err)
					return
				}
			}
		}
	}()

	return errChan
}

// Pipeline represents a single file processing pipeline
type pipeline struct {
	reader    Reader
	decoder   Decoder
	processor Processor
	writer    Writer
}

func newPipeline(reader Reader, decoder Decoder, processor Processor, writer Writer) *pipeline {
	return &pipeline{
		reader:    reader,
		decoder:   decoder,
		processor: processor,
		writer:    writer,
	}
}

func (p *pipeline) execute(ctx context.Context, cancel context.CancelFunc, wg *sync.WaitGroup) error {
	defer wg.Done()

	lineChan, readErrChan := p.reader.readLines(ctx)
	processedChan := make(chan string)
	writeErrChan := p.writer.writeLines(ctx, processedChan)

	// Process lines
	go func() {
		defer close(processedChan)

		for {
			select {
			case <-ctx.Done():
				return
			case line, ok := <-lineChan:
				if !ok {
					return
				}

				msg, err := p.decoder.decode(line)
				if err != nil {
					cancel()
					return
				}

				processed, err := p.processor.process(ctx, msg)
				if err != nil {
					if err != context.Canceled {
						cancel()
					}
					return
				}

				select {
				case <-ctx.Done():
					return
				case processedChan <- processed:
				}
			}
		}
	}()

	// Handle errors
	for {
		select {
		case err, ok := <-readErrChan:
			if !ok {
				readErrChan = nil
			} else if err != nil {
				cancel()
				return fmt.Errorf("read error: %w", err)
			}
		case err, ok := <-writeErrChan:
			if !ok {
				writeErrChan = nil
			} else if err != nil {
				cancel()
				return fmt.Errorf("write error: %w", err)
			}
		}

		if readErrChan == nil && writeErrChan == nil {
			return nil
		}
	}
}

// PipelineCoordinator implements Coordinator
type pipelineCoordinator struct {
	pipelines []pipeline
}

func newPipelineCoordinator(pipelines []pipeline) Coordinator {
	return &pipelineCoordinator{pipelines: pipelines}
}

func (pc *pipelineCoordinator) coordinate(ctx context.Context, cancel context.CancelFunc) error {
	var wg sync.WaitGroup
	errChan := make(chan error, len(pc.pipelines))

	for i := range pc.pipelines {
		wg.Add(1)
		go func(p pipeline) {
			if err := p.execute(ctx, cancel, &wg); err != nil {
				errChan <- err
			}
		}(pc.pipelines[i])
	}

	// Wait for all pipelines to complete
	go func() {
		wg.Wait()
		close(errChan)
	}()

	// Return first error if any
	for err := range errChan {
		if err != nil {
			return err
		}
	}

	return nil
}

func main() {
	// Configuration
	fileMap := map[string]string{
		"file1.txt": "out1.txt",
		"file2.txt": "out2.txt",
		"file3.txt": "out3.txt",
	}

	// Build pipelines by composing components
	pipelines := make([]pipeline, 0, len(fileMap))
	for inFile, outFile := range fileMap {
		p := newPipeline(
			newFileReader(inFile),
			newJSONDecoder(),
			newDelayProcessor(5*time.Second),
			newMultiWriter(outFile),
		)
		pipelines = append(pipelines, *p)
	}

	// Coordinate execution
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	coordinator := newPipelineCoordinator(pipelines)
	if err := coordinator.coordinate(ctx, cancel); err != nil {
		fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		return
	}
}
