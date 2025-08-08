package main

import (
	"context"
	"fmt"
	"io"
	"log"
	"net"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"
	pb "github.com/kynmh69/study-grpc/pb/proto" // 生成されたパッケージ
)

// サーバー構造体
type server struct {
	pb.UnimplementedGreetingServiceServer
}

// 単一リクエスト・レスポンスの実装
func (s *server) SayHello(ctx context.Context, req *pb.HelloRequest) (*pb.HelloResponse, error) {
	log.Printf("Received: %v in %v", req.Name, req.Language)
	
	// 言語に応じた挨拶を返す
	var greeting string
	switch req.Language {
	case "ja":
		greeting = fmt.Sprintf("こんにちは、%sさん！", req.Name)
	case "en":
		greeting = fmt.Sprintf("Hello, %s!", req.Name)
	case "es":
		greeting = fmt.Sprintf("¡Hola, %s!", req.Name)
	default:
		greeting = fmt.Sprintf("Hello, %s!", req.Name)
	}
	
	return &pb.HelloResponse{
		Message:   greeting,
		Timestamp: time.Now().Unix(),
	}, nil
}

// サーバーストリーミングの実装
func (s *server) ListGreetings(req *pb.ListRequest, stream pb.GreetingService_ListGreetingsServer) error {
	log.Printf("ListGreetings called with count: %d", req.Count)
	
	languages := []string{"en", "ja", "es", "fr", "de"}
	names := []string{"Alice", "Bob", "Charlie", "Diana", "Eve"}
	
	for i := 0; i < int(req.Count); i++ {
		// 定期的にメッセージを送信
		time.Sleep(500 * time.Millisecond)
		
		lang := languages[i%len(languages)]
		name := names[i%len(names)]
		
		var greeting string
		switch lang {
		case "ja":
			greeting = fmt.Sprintf("こんにちは、%sさん！", name)
		case "es":
			greeting = fmt.Sprintf("¡Hola, %s!", name)
		case "fr":
			greeting = fmt.Sprintf("Bonjour, %s!", name)
		case "de":
			greeting = fmt.Sprintf("Hallo, %s!", name)
		default:
			greeting = fmt.Sprintf("Hello, %s!", name)
		}
		
		response := &pb.HelloResponse{
			Message:   greeting,
			Timestamp: time.Now().Unix(),
		}
		
		if err := stream.Send(response); err != nil {
			return err
		}
	}
	
	return nil
}

// クライアントストリーミングの実装
func (s *server) CollectGreetings(stream pb.GreetingService_CollectGreetingsServer) error {
	var names []string
	count := 0
	
	for {
		req, err := stream.Recv()
		if err == io.EOF {
			// ストリーム終了
			return stream.SendAndClose(&pb.SummaryResponse{
				ReceivedCount: int32(count),
				Names:         names,
			})
		}
		if err != nil {
			return err
		}
		
		log.Printf("Received greeting from: %s", req.Name)
		names = append(names, req.Name)
		count++
	}
}

// 双方向ストリーミングの実装
func (s *server) Chat(stream pb.GreetingService_ChatServer) error {
	log.Println("Chat session started")
	
	for {
		msg, err := stream.Recv()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		
		log.Printf("Chat message from %s: %s", msg.User, msg.Message)
		
		// エコーバック（実際のアプリケーションでは、他のクライアントにブロードキャストなど）
		response := &pb.ChatMessage{
			User:      "Server",
			Message:   fmt.Sprintf("Echo: %s", msg.Message),
			Timestamp: time.Now().Unix(),
		}
		
		if err := stream.Send(response); err != nil {
			return err
		}
	}
}

func main() {
	// TCPリスナーを作成
	lis, err := net.Listen("tcp", ":50051")
	if err != nil {
		log.Fatalf("Failed to listen: %v", err)
	}
	
	// gRPCサーバーを作成
	opts := []grpc.ServerOption{
		grpc.MaxRecvMsgSize(1024 * 1024 * 10), // 10MB
	}
	s := grpc.NewServer(opts...)
	
	// サービスを登録
	pb.RegisterGreetingServiceServer(s, &server{})
	
	// リフレクションを有効化（デバッグ用）
	reflection.Register(s)
	
	log.Printf("gRPC server listening on %v", lis.Addr())
	
	// サーバーを起動
	if err := s.Serve(lis); err != nil {
		log.Fatalf("Failed to serve: %v", err)
	}
}
