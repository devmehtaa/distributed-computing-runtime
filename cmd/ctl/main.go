// ctl is a minimal operator client for inspecting a running coordinator and
// submitting independent SUM tasks.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"strconv"
	"time"

	membershipv1 "github.com/devmehtaa/distributed-computing-runtime/gen/membership/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func main() {
	address := flag.String("address", "localhost:50051", "coordinator address")
	flag.Parse()
	if flag.NArg() == 0 {
		usage()
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, err := grpc.DialContext(ctx, *address, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithBlock())
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close()
	client := membershipv1.NewMembershipServiceClient(conn)

	switch flag.Arg(0) {
	case "workers":
		response, err := client.ListWorkers(ctx, &membershipv1.ListWorkersRequest{})
		if err != nil {
			log.Fatal(err)
		}
		for _, worker := range response.GetWorkers() {
			fmt.Printf("%s\t%s\t%s\tload=%dCPU/%dMB\tlast-heartbeat=%s\n", worker.GetId(), worker.GetHostname(), worker.GetStatus(), worker.GetUsedCpuCores(), worker.GetUsedMemoryMb(), time.UnixMilli(worker.GetLastHeartbeatUnixMilli()).Format(time.RFC3339Nano))
		}
	case "submit-sum":
		if flag.NArg() < 2 {
			usage()
			return
		}
		numbers := make([]int64, 0, flag.NArg()-1)
		for _, arg := range flag.Args()[1:] {
			number, err := strconv.ParseInt(arg, 10, 64)
			if err != nil {
				log.Fatalf("invalid number %q: %v", arg, err)
			}
			numbers = append(numbers, number)
		}
		response, err := client.SubmitTask(ctx, &membershipv1.SubmitTaskRequest{Operation: "SUM", Numbers: numbers})
		if err != nil {
			log.Fatal(err)
		}
		fmt.Printf("%s\t%s\n", response.GetTaskId(), response.GetStatus())
	case "submit-mapreduce":
		if flag.NArg() < 4 {
			usage()
			return
		}
		partitions, err := strconv.Atoi(flag.Arg(1))
		if err != nil {
			log.Fatalf("invalid partition count: %v", err)
		}
		numbers := make([]int64, 0, flag.NArg()-3)
		for _, arg := range flag.Args()[3:] {
			number, err := strconv.ParseInt(arg, 10, 64)
			if err != nil {
				log.Fatalf("invalid number %q: %v", arg, err)
			}
			numbers = append(numbers, number)
		}
		response, err := client.SubmitMapReduce(ctx, &membershipv1.SubmitMapReduceRequest{Partitions: int32(partitions), MapOperation: flag.Arg(2), Numbers: numbers})
		if err != nil {
			log.Fatal(err)
		}
		fmt.Printf("%s\t%s\n", response.GetJobId(), response.GetStatus())
	case "job":
		if flag.NArg() != 2 {
			usage()
			return
		}
		response, err := client.GetJob(ctx, &membershipv1.GetJobRequest{JobId: flag.Arg(1)})
		if err != nil {
			log.Fatal(err)
		}
		fmt.Printf("%s\t%s\tresult=%d\terror=%s\n", response.GetJobId(), response.GetStatus(), response.GetResult(), response.GetError())
	default:
		usage()
	}
}

func usage() {
	fmt.Fprintf(os.Stderr, "usage: ctl [-address host:port] workers | submit-sum <number> [number ...] | submit-mapreduce <partitions> <MAP_IDENTITY|MAP_SQUARE> <number> [number ...] | job <job-id>\n")
}
