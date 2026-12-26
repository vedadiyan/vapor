package vapor_test

import (
	"fmt"
	"io"
	"log"
	"net/http"
	"time"

	"github.com/vedadiyan/vapor"
	vaporhttp "github.com/vedadiyan/vapor/http"
)

func Example() {
	srv := vapor.Use(
		vaporhttp.New(vaporhttp.WithReadHeaderTimeout(5*time.Second)),
		vapor.RequestID(),
		vapor.Timeout(10*time.Second),
	)

	if err := srv.HandleFunc("GET /users/:id", func(r vapor.Request) vapor.Response {
		return vapor.NewJSONResponse(200, map[string]string{"id": r.Params()["id"]})
	}); err != nil {
		log.Fatal(err)
	}

	if err := srv.Listen("127.0.0.1:18090"); err != nil {
		log.Fatal(err)
	}

	res, err := http.Get("http://127.0.0.1:18090/users/42")
	if err != nil {
		log.Fatal(err)
	}
	defer res.Body.Close()
	body, _ := io.ReadAll(res.Body)
	fmt.Println(res.StatusCode, string(body))

	if err := srv.Shutdown(); err != nil {
		log.Fatal(err)
	}
	srv.Wait()

	// Output: 200 {"id":"42"}
}
