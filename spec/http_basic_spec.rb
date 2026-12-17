# frozen_string_literal: true

# The wire works. Real sockets, real HTTP: no rack-test fakery.
RSpec.describe "HTTP basics" do
  let(:hello_app) do
    lambda do |env|
      [200, {"content-type" => "text/plain", "x-kino" => "yes"},
        ["Hello from #{env["REQUEST_METHOD"]} #{env["PATH_INFO"]}"]]
    end
  end

  it "serves a GET request" do
    with_server(hello_app) do |host, port|
      response = Net::HTTP.get_response(host, "/greetings", port)

      expect(response.code).to eq("200")
      expect(response.body).to eq("Hello from GET /greetings")
      expect(response["x-kino"]).to eq("yes")
    end
  end

  it "exposes request headers and query string in the env" do
    echo_env = lambda do |env|
      body = "#{env["QUERY_STRING"]}|#{env["HTTP_X_REQUEST_ID"]}|#{env["SERVER_NAME"]}"
      [200, {"content-type" => "text/plain"}, [body]]
    end

    with_server(echo_env) do |host, port|
      http = Net::HTTP.new(host, port)
      response = http.get("/echo?a=1&b=2", {"x-request-id" => "abc-123"})

      expect(response.body).to eq("a=1&b=2|abc-123|127.0.0.1")
    end
  end

  each_mode do |mode|
    context "with a header spelled with underscores, which shares its dash spelling's env key" do
      # The HTTP_X_*, HTTP_CONTENT_* and HTTP_TRANSFER_* entries of the env a GET with these
      # header lines reaches the app with: one "KEY=value" each, sorted.
      define_method(:env_lines) do |*headers|
        echo = Ractor.shareable_proc do |env|
          shown = env.select { |key, _| key.start_with?("HTTP_X_", "HTTP_CONTENT_", "HTTP_TRANSFER_") }
          [200, {"content-type" => "text/plain"}, [shown.sort.map { |key, value| "#{key}=#{value}" }.join("\n")]]
        end
        request = "GET / HTTP/1.1\r\nHost: x\r\nConnection: close\r\n#{headers.join("\r\n")}\r\n\r\n"
        with_server(echo, mode: mode) do |_, port|
          response_body_of(raw_exchange(port, request)).split("\n")
        end
      end

      it "keeps the dash spelling's value, whichever comes first" do
        lines = env_lines("X-Forwarded-For: 203.0.113.9", "X_forwarded_for: 6.6.6.6",
          "X-Real_IP: 6.6.6.6", "X-Real-IP: 203.0.113.9")

        expect(lines).to eq(["HTTP_X_FORWARDED_FOR=203.0.113.9", "HTTP_X_REAL_IP=203.0.113.9"])
      end

      it "passes it under that key when alone, but never as a framing or content header" do
        lines = env_lines("X_Request_Id: abc-123", "Content_Type: text/html",
          "Content_Length: 5", "Transfer_Encoding: chunked")

        expect(lines).to eq(["HTTP_X_REQUEST_ID=abc-123"])
      end
    end
  end

  it "resolves SERVER_NAME and SERVER_PORT per Host header (cached values stay distinct)" do
    echo_host = lambda do |env|
      [200, {"content-type" => "text/plain"}, ["#{env["SERVER_NAME"]}:#{env["SERVER_PORT"]}"]]
    end

    with_server(echo_host) do |host, port|
      http = Net::HTTP.new(host, port)
      first = http.get("/", {"Host" => "alpha.example:8080"}).body
      second = http.get("/", {"Host" => "beta.example:9090"}).body
      third = http.get("/", {"Host" => "alpha.example:8080"}).body

      expect(first).to eq("alpha.example:8080")
      expect(second).to eq("beta.example:9090")
      expect(third).to eq("alpha.example:8080")
    end
  end

  each_mode do |mode|
    it "takes SERVER_PORT for a Host without a port from the server it reached, of two in one process" do
      echo_host = Ractor.shareable_proc do |env|
        [200, {"content-type" => "text/plain"}, ["#{env["SERVER_NAME"]}:#{env["SERVER_PORT"]}"]]
      end

      with_server(echo_host, mode: mode) do |host, first|
        with_server(echo_host, mode: mode) do |_, second|
          answers = [first, second, first].map do |port|
            Net::HTTP.new(host, port).get("/", {"Host" => "portless.example"}).body
          end
          expect(answers).to eq([first, second, first].map { "portless.example:#{it}" })
        end
      end
    end
  end

  each_mode do |mode|
    it "raises in the app reading a body its client cut short, never handing the part over as whole" do
      read_body = Ractor.shareable_proc do |env|
        [200, {"content-type" => "text/plain"}, ["read #{env["rack.input"].read.bytesize}"]]
      end

      log = capture_native_stderr do
        with_server(read_body, mode: mode) do |_host, port|
          socket = client_socket(port)
          socket.write("POST / HTTP/1.1\r\nhost: x\r\ncontent-length: 20\r\n\r\namount=10")
          socket.close_write
          answer = begin
            socket.read
          rescue Errno::ECONNRESET
            ""
          end
          socket.close

          expect(answer).not_to include("read 9")
        end
      end
      expect(log).to include("request body ended before it was complete")
    end
  end

  it "interns low-cardinality header values as frozen strings" do
    echo = lambda do |env|
      ua = env["HTTP_USER_AGENT"]
      cookie = env["HTTP_COOKIE"]
      body = "ua=#{ua}:#{ua.frozen?}|cookie_frozen=#{cookie.frozen?}"
      [200, {"content-type" => "text/plain"}, [body]]
    end

    with_server(echo) do |host, port|
      http = Net::HTTP.new(host, port)
      headers = {"user-agent" => "kino-spec/1.0", "cookie" => "a=1"}
      response = http.get("/", headers)

      # A repeated UA comes from the value cache (frozen); a cookie is
      # per-user data and stays a fresh mutable string.
      expect(response.body).to eq("ua=kino-spec/1.0:true|cookie_frozen=false")

      # An oversized value skips the cache: fresh and mutable.
      huge = "x" * 600
      response = http.get("/", {"user-agent" => huge, "cookie" => "a=1"})
      expect(response.body).to eq("ua=#{huge}:false|cookie_frozen=false")
    end
  end

  it "round-trips a POST body" do
    echo_body = lambda do |env|
      [200, {"content-type" => "application/octet-stream"}, [env["rack.input"].read]]
    end

    with_server(echo_body) do |host, port|
      http = Net::HTTP.new(host, port)
      response = http.post("/upload", "some posted bytes", {"content-type" => "text/plain"})

      expect(response.code).to eq("200")
      expect(response.body).to eq("some posted bytes")
    end
  end

  it "returns 500 when the app raises" do
    boom = ->(_env) { raise "kaput" }

    with_server(boom) do |host, port|
      response = Net::HTTP.get_response(host, "/", port)

      expect(response.code).to eq("500")
      expect(response.body).to include("Internal Server Error")
    end
  end

  it "keeps serving after an app error" do
    flaky = lambda do |env|
      raise "kaput" if env["PATH_INFO"] == "/boom"

      [200, {"content-type" => "text/plain"}, ["still alive"]]
    end

    with_server(flaky) do |host, port|
      expect(Net::HTTP.get_response(host, "/boom", port).code).to eq("500")
      expect(Net::HTTP.get_response(host, "/ok", port).body).to eq("still alive")
    end
  end

  it "stops cleanly: port released, worker threads gone" do
    server = Kino::Server.new(hello_app).start
    port = server.port
    expect(Net::HTTP.get_response("127.0.0.1", "/", port).code).to eq("200")

    threads_before = Thread.list.size
    server.shutdown

    expect(Thread.list.size).to be < threads_before
    expect do
      Net::HTTP.start("127.0.0.1", port, open_timeout: 0.5) { |http| http.get("/") }
    end.to raise_error(SystemCallError)
  end
end
