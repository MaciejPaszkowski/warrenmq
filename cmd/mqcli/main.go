package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
)

type cli struct {
	mgmtAddr string
	client   *http.Client
	username string
	password string
}

func main() {
	addr := flag.String("addr", "http://localhost:15672", "management API base URL")
	flag.Parse()
	c := cli{
		mgmtAddr: strings.TrimRight(*addr, "/"), client: &http.Client{},
		username: os.Getenv("WARRENMQ_USERNAME"), password: os.Getenv("WARRENMQ_PASSWORD"),
	}
	if c.username == "" {
		c.username = "guest"
	}
	if c.password == "" {
		c.password = "guest"
	}

	args := flag.Args()
	if len(args) == 0 {
		usage()
		os.Exit(1)
	}
	cmd, args := args[0], args[1:]
	switch cmd {
	case "health":
		c.health()
	case "status":
		c.overview()
	case "queue", "queues":
		if len(args) == 0 {
			c.listQueues()
		} else {
			sub(args, c)
		}
	case "exchange", "exchanges":
		c.listExchanges()
	case "binding", "bindings":
		c.listBindings()
	case "purge":
		if len(args) < 1 {
			fmt.Println("usage: mqcli purge <queue>")
			os.Exit(1)
		}
		c.purge(args[0])
	case "delete-queue":
		if len(args) < 1 {
			fmt.Println("usage: mqcli delete-queue <queue>")
			os.Exit(1)
		}
		c.deleteQueue(args[0])
	case "help", "-h", "--help":
		usage()
	default:
		fmt.Printf("unknown command %q\n", cmd)
		usage()
		os.Exit(1)
	}
}

func sub(args []string, c cli) {
	switch args[0] {
	case "list":
		c.listQueues()
	case "purge":
		if len(args) < 2 {
			fmt.Println("usage: mqcli queue purge <name>")
			os.Exit(1)
		}
		c.purge(args[1])
	case "delete":
		if len(args) < 2 {
			fmt.Println("usage: mqcli queue delete <name>")
			os.Exit(1)
		}
		c.deleteQueue(args[1])
	default:
		fmt.Printf("unknown queue subcommand %q\n", args[0])
		os.Exit(1)
	}
}

func usage() {
	fmt.Print(`mqcli - warrenmq management CLI

Commands:
  health                 require the broker readiness endpoint to return 200
  status                 show broker overview
  queue list             list queues
  queue purge <name>     purge messages from a queue
  queue delete <name>    delete a queue
  exchange               list exchanges
  bindings               list bindings
  purge <queue>          shortcut for queue purge
  delete-queue <queue>   shortcut for queue delete

Flags:
  -addr <url>  management API base URL (default http://localhost:15672)
`)
}

func (c cli) get(path string) ([]byte, error) {
	req, err := http.NewRequest(http.MethodGet, c.mgmtAddr+path, nil)
	if err != nil {
		return nil, err
	}
	resp, err := c.do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		return nil, fmt.Errorf("management API returned %s: %s", resp.Status, strings.TrimSpace(string(body)))
	}
	return body, nil
}

func (c cli) do(req *http.Request) (*http.Response, error) {
	req.SetBasicAuth(c.username, c.password)
	return c.client.Do(req)
}

func (c cli) overview() {
	b, err := c.get("/api/overview")
	if err != nil {
		fmt.Println("error:", err)
		os.Exit(1)
	}
	printJSON(b)
}

func (c cli) health() {
	if _, err := c.get("/readyz"); err != nil {
		fmt.Fprintln(os.Stderr, "not ready:", err)
		os.Exit(1)
	}
	fmt.Println("ready")
}

func (c cli) listQueues() {
	b, err := c.get("/api/queues")
	if err != nil {
		fmt.Println("error:", err)
		os.Exit(1)
	}
	printJSON(b)
}

func (c cli) listExchanges() {
	b, err := c.get("/api/exchanges")
	if err != nil {
		fmt.Println("error:", err)
		os.Exit(1)
	}
	printJSON(b)
}

func (c cli) listBindings() {
	b, err := c.get("/api/bindings")
	if err != nil {
		fmt.Println("error:", err)
		os.Exit(1)
	}
	printJSON(b)
}

func (c cli) purge(queue string) {
	req, _ := http.NewRequest(http.MethodPost, c.mgmtAddr+"/api/queues/"+url.PathEscape(queue)+"/purge", nil)
	resp, err := c.do(req)
	if err != nil {
		fmt.Println("error:", err)
		os.Exit(1)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	fmt.Printf("purged %s -> %s\n", queue, string(b))
}

func (c cli) deleteQueue(queue string) {
	req, _ := http.NewRequest(http.MethodDelete, c.mgmtAddr+"/api/queues/"+url.PathEscape(queue), nil)
	resp, err := c.do(req)
	if err != nil {
		fmt.Println("error:", err)
		os.Exit(1)
	}
	defer resp.Body.Close()
	fmt.Printf("deleted %s -> %s\n", queue, resp.Status)
}

func printJSON(b []byte) {
	var v interface{}
	if err := json.Unmarshal(b, &v); err != nil {
		fmt.Println(string(b))
		return
	}
	pretty, _ := json.MarshalIndent(v, "", "  ")
	fmt.Println(string(pretty))
}
