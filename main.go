package main

import (
	"bufio"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"

	"github.com/pkg/sftp"
	"github.com/schollz/progressbar/v3"
	"golang.org/x/crypto/ssh"
	"golang.org/x/term"
)

type Config struct {
	LocalDir  string
	RemoteDir string
	Host      string
	Port      string
	User      string
	Password  string
}

func main() {
	config := promptConfig()

	sshConfig := &ssh.ClientConfig{
		User: config.User,
		Auth: []ssh.AuthMethod{
			ssh.Password(config.Password),
		},
		HostKeyCallback: ssh.InsecureIgnoreHostKey(), // Note: In production, you should use a more secure callback
	}

	addr := fmt.Sprintf("%s:%s", config.Host, config.Port)
	conn, err := ssh.Dial("tcp", addr, sshConfig)
	if err != nil {
		log.Fatalf("Failed to dial: %s", err)
	}
	defer conn.Close()

	client, err := sftp.NewClient(conn)
	if err != nil {
		log.Fatalf("Failed to create SFTP client: %s", err)
	}
	defer client.Close()

	// Ensure remote base directory exists
	err = client.MkdirAll(config.RemoteDir)
	if err != nil {
		log.Fatalf("Failed to create remote directory: %s", err)
	}

	filesToBackup := []string{}
	err = filepath.Walk(config.LocalDir, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if !info.IsDir() {
			filesToBackup = append(filesToBackup, path)
		}
		return nil
	})
	if err != nil {
		log.Fatalf("Failed to walk local directory: %s", err)
	}

	const numWorkers = 10
	jobs := make(chan string, len(filesToBackup))
	var wg sync.WaitGroup

	bar := progressbar.NewOptions(len(filesToBackup),
		progressbar.OptionSetDescription("Backing up files"),
		progressbar.OptionSetWriter(os.Stderr),
		progressbar.OptionShowCount(),
		progressbar.OptionShowIts(),
		progressbar.OptionOnCompletion(func() {
			fmt.Fprint(os.Stderr, "\n")
		}),
	)

	for w := 1; w <= numWorkers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for path := range jobs {
				backupFile(client, path, config)
				bar.Add(1)
			}
		}()
	}

	for _, path := range filesToBackup {
		jobs <- path
	}
	close(jobs)
	wg.Wait()

	fmt.Println("\nBackup completed.")
}

func promptConfig() Config {
	reader := bufio.NewReader(os.Stdin)

	fmt.Print("Local directory to backup: ")
	localDir, _ := reader.ReadString('\n')
	localDir = strings.TrimSpace(localDir)

	fmt.Print("SFTP Host: ")
	host, _ := reader.ReadString('\n')
	host = strings.TrimSpace(host)

	fmt.Print("SFTP Port (default 22): ")
	port, _ := reader.ReadString('\n')
	port = strings.TrimSpace(port)
	if port == "" {
		port = "22"
	}

	fmt.Print("SFTP User: ")
	user, _ := reader.ReadString('\n')
	user = strings.TrimSpace(user)

	fmt.Print("SFTP Password: ")
	bytePassword, _ := term.ReadPassword(int(syscall.Stdin))
	fmt.Println()
	password := string(bytePassword)

	fmt.Print("Remote directory on SFTP server: ")
	remoteDir, _ := reader.ReadString('\n')
	remoteDir = strings.TrimSpace(remoteDir)

	return Config{
		LocalDir:  localDir,
		RemoteDir: remoteDir,
		Host:      host,
		Port:      port,
		User:      user,
		Password:  password,
	}
}

func backupFile(client *sftp.Client, localPath string, config Config) {
	relPath, err := filepath.Rel(config.LocalDir, localPath)
	if err != nil {
		log.Printf("Error getting relative path for %s: %v", localPath, err)
		return
	}

	remotePath := filepath.Join(config.RemoteDir, relPath)
	// SFTP usually uses forward slashes regardless of client OS
	remotePath = filepath.ToSlash(remotePath)

	localInfo, err := os.Stat(localPath)
	if err != nil {
		log.Printf("Error stating local file %s: %v", localPath, err)
		return
	}

	remoteInfo, err := client.Stat(remotePath)
	if err == nil {
		// Remote file exists
		if remoteInfo.Size() == localInfo.Size() {
			// Sizes are equal, skip
			return
		}
		// Sizes differ, remove remote file
		err = client.Remove(remotePath)
		if err != nil {
			log.Printf("Error removing remote file %s: %v", remotePath, err)
			return
		}
	}

	// Ensure remote directory exists
	err = client.MkdirAll(filepath.Dir(remotePath))
	if err != nil {
		log.Printf("Error creating remote directory for %s: %v", remotePath, err)
		return
	}

	fmt.Printf("\r\033[KUploading %s -> %s\n", localPath, remotePath)

	localFile, err := os.Open(localPath)
	if err != nil {
		log.Printf("Error opening local file %s: %v", localPath, err)
		return
	}
	defer localFile.Close()

	remoteFile, err := client.Create(remotePath)
	if err != nil {
		log.Printf("Error creating remote file %s: %v", remotePath, err)
		return
	}
	defer remoteFile.Close()

	_, err = io.Copy(remoteFile, localFile)
	if err != nil {
		log.Printf("Error copying to remote file %s: %v", remotePath, err)
	}
}
