package org.example.netty_ex_2;

import io.netty.bootstrap.Bootstrap;
import io.netty.channel.*;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioSocketChannel;
import io.netty.handler.codec.string.StringDecoder;
import io.netty.handler.codec.string.StringEncoder;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;

public class NettyTCPClient {
    private final String host = "localhost";
    private final int port = 9000;

    public void start() throws InterruptedException {
        EventLoopGroup group = new NioEventLoopGroup();
        try {
            Bootstrap bootstrap = new Bootstrap();

            bootstrap.group(group)
                    .channel(NioSocketChannel.class)
                    .option(ChannelOption.SO_KEEPALIVE, true)
                    .handler(new ChannelInitializer<SocketChannel>() {
                        @Override
                        protected void initChannel(SocketChannel ch) {
                            ch.pipeline().addLast(
                                    new StringDecoder(),
                                    new StringEncoder(),
                                    new ClientHandler()
                            );
                        }
                    });

            Channel channel = bootstrap.connect(host, port).sync().channel();
            System.out.println("Client connected to server: " + host + ":" + port);

            BufferedReader in = new BufferedReader(new InputStreamReader(System.in));
            while (true) {
                String line = in.readLine();
                if (line == null || "exit".equalsIgnoreCase(line)) {
                    break;
                }

                channel.writeAndFlush(line + "\n");
            }

            channel.closeFuture().sync();
        } catch (IOException e) {
            throw new RuntimeException(e);
        } finally {
            group.shutdownGracefully();
        }
    }

    private static class ClientHandler extends SimpleChannelInboundHandler<String> {
        @Override
        protected void channelRead0(ChannelHandlerContext ctx, String msg) {
            // Displays all received messages (Echo and chat messages)
            System.out.println(msg);
        }

        @Override
        public void channelActive(ChannelHandlerContext ctx) {
            System.out.println("Type your message and press Enter (or type 'exit' to quit):");
        }

        @Override
        public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
            System.err.println("Error: " + cause.getMessage());
            ctx.close();
        }
    }

    public static void main(String[] args) throws InterruptedException {
        new NettyTCPClient().start();
    }
}