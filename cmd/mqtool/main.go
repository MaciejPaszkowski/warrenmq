// Command mqtool provides offline operational utilities for warrenmq.
package main

import (
	"flag"
	"fmt"
	"os"

	"github.com/maciej/warrenmq/internal/backup"
)

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	var err error
	switch os.Args[1] {
	case "backup":
		flags := flag.NewFlagSet("backup", flag.ContinueOnError)
		data := flags.String("data", "", "absolute path to the stopped broker data directory")
		output := flags.String("output", "", "absolute path to a new .tar.gz archive")
		if parseErr := flags.Parse(os.Args[2:]); parseErr != nil {
			os.Exit(2)
		}
		err = backup.Create(*data, *output)
	case "verify":
		flags := flag.NewFlagSet("verify", flag.ContinueOnError)
		archive := flags.String("archive", "", "absolute path to a backup archive")
		if parseErr := flags.Parse(os.Args[2:]); parseErr != nil {
			os.Exit(2)
		}
		err = backup.Verify(*archive)
	case "restore":
		flags := flag.NewFlagSet("restore", flag.ContinueOnError)
		archive := flags.String("archive", "", "absolute path to a backup archive")
		target := flags.String("target", "", "absolute path to an existing empty target directory")
		if parseErr := flags.Parse(os.Args[2:]); parseErr != nil {
			os.Exit(2)
		}
		err = backup.Restore(*archive, *target)
	case "bundle-backup":
		flags := flag.NewFlagSet("bundle-backup", flag.ContinueOnError)
		brokerData := flags.String("broker-data", "", "absolute path to the stopped broker data directory")
		applicationDB := flags.String("application-db", "", "absolute path to the stopped application SQLite database")
		output := flags.String("output", "", "absolute path to a new system backup archive")
		if parseErr := flags.Parse(os.Args[2:]); parseErr != nil {
			os.Exit(2)
		}
		err = backup.CreateBundle(*brokerData, *applicationDB, *output)
	case "bundle-verify":
		flags := flag.NewFlagSet("bundle-verify", flag.ContinueOnError)
		archive := flags.String("archive", "", "absolute path to a system backup archive")
		if parseErr := flags.Parse(os.Args[2:]); parseErr != nil {
			os.Exit(2)
		}
		err = backup.VerifyBundle(*archive)
	case "bundle-restore":
		flags := flag.NewFlagSet("bundle-restore", flag.ContinueOnError)
		archive := flags.String("archive", "", "absolute path to a system backup archive")
		brokerTarget := flags.String("broker-target", "", "absolute path to an existing empty broker target directory")
		applicationTarget := flags.String("application-target", "", "absolute path to an existing empty application target directory")
		if parseErr := flags.Parse(os.Args[2:]); parseErr != nil {
			os.Exit(2)
		}
		err = backup.RestoreBundle(*archive, *brokerTarget, *applicationTarget)
	default:
		usage()
		os.Exit(2)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "mqtool:", err)
		os.Exit(1)
	}
	fmt.Println(os.Args[1], "completed successfully")
}

func usage() {
	fmt.Fprintln(os.Stderr, "Usage:")
	fmt.Fprintln(os.Stderr, "  mqtool backup  -data ABSOLUTE_DATA_DIR -output ABSOLUTE_ARCHIVE.tar.gz")
	fmt.Fprintln(os.Stderr, "  mqtool verify  -archive ABSOLUTE_ARCHIVE.tar.gz")
	fmt.Fprintln(os.Stderr, "  mqtool restore -archive ABSOLUTE_ARCHIVE.tar.gz -target ABSOLUTE_EMPTY_DIR")
	fmt.Fprintln(os.Stderr, "  mqtool bundle-backup  -broker-data ABS -application-db ABS -output ABS")
	fmt.Fprintln(os.Stderr, "  mqtool bundle-verify  -archive ABS")
	fmt.Fprintln(os.Stderr, "  mqtool bundle-restore -archive ABS -broker-target ABS -application-target ABS")
}
