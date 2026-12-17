# frozen_string_literal: true

require "stringio"

# A request whose Host is missing (HTTP/1.1), repeated or invalid, whose target is in a form its
# method may not use or names userinfo, or whose target holds a raw brace or a byte past ASCII,
# gets a 400 and its connection closed before any worker runs: through hyper, and on a
# worker_loop's inline connections, which hand such a head back to hyper for that answer.
RSpec.describe "Malformed request heads" do
  # Raw requests, each with whether it reaches the app.
  let(:heads) do
    {
      "GET / HTTP/1.1\r\nhost: kino.test:8080\r\n\r\n" => true,
      "GET / HTTP/1.1\r\nhost:\r\n\r\n" => true,
      "GET /a[0]?q[]=1 HTTP/1.1\r\nhost: [::1]:80\r\n\r\n" => true,
      "GET / HTTP/1.1\r\n\r\n" => false,
      "GET / HTTP/1.1\r\nhost: good.example\r\nhost: evil.example\r\n\r\n" => false,
      "GET / HTTP/1.1\r\nhost: admin@kino.test\r\n\r\n" => false,
      "GET / HTTP/1.1\r\nhost: kino.test:+80\r\n\r\n" => false,
      "GET evil.example:443 HTTP/1.1\r\nhost: good.example\r\n\r\n" => false,
      "GET http://admin:pw@abs.example/ HTTP/1.1\r\nhost: abs.example\r\n\r\n" => false,
      "GET /{x} HTTP/1.1\r\nhost: kino.test\r\n\r\n" => false,
      "GET /café HTTP/1.1\r\nhost: kino.test\r\n\r\n" => false
    }
  end

  let(:app) { Ractor.shareable_proc { |_env| [200, {"content-type" => "text/plain"}, ["reached"]] } }

  # The answers on a connection that sends `head`, then a GET that closes: [status line, headers,
  # body] each, read until the server ends the connection.
  def answers(port, head)
    io = StringIO.new(raw_exchange(port, head.b + "GET /next HTTP/1.1\r\nhost: x\r\nconnection: close\r\n\r\n"))
    answers = []
    answers << read_response(io) until io.eof?
    answers
  end

  # A head that reaches the app is answered, as is the GET behind it; one refused gets the 400,
  # and the GET behind it nothing, as the connection ended.
  def expect_heads_answered(port)
    heads.each do |head, reaches|
      got = answers(port, head)
      if reaches
        expect(got.map { |status, _, body| [status, body] }).to eq([["HTTP/1.1 200 OK", "reached"]] * 2), head.inspect
      else
        status, headers, body = got.first
        expect([got.size, status, headers["connection"], body])
          .to eq([1, "HTTP/1.1 400 Bad Request", "close", "Bad Request\n"]), head.inspect
      end
    end
  end

  each_mode do |mode|
    it "answers a 400 and closes the connection through hyper" do
      with_server(app, mode: mode) { |_, port| expect_heads_answered(port) }
    end

    it "answers the same on a worker_loop's inline connections, which hand the head back to hyper" do
      with_inline_server(app, mode: mode) do |_, port, server|
        expect_heads_answered(port)
        refused = heads.count { |_, reaches| !reaches }
        expect(server.stats[:inline]).to include(requests: (heads.size - refused) * 2, handbacks: refused)
      end
    end
  end
end
