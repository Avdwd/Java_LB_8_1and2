package org.example.netty_ex_1;

import io.netty.bootstrap.Bootstrap;
import io.netty.channel.*;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioSocketChannel;
import io.netty.handler.codec.string.StringDecoder;
import io.netty.handler.codec.string.StringEncoder;
import java.util.concurrent.TimeUnit; // Для паузи між повідомленнями

public class NettyTCPClient {
    private final String host;
    private final int port;

    public NettyTCPClient(String host, int port) {
        this.host = host;
        this.port = port;
    }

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
            System.out.println(" Connected to server: " + host + ":" + port);


            new Thread(() -> {
                try {
                    int counter = 1;
                    while (channel.isActive()) {
                        String msg = "Auto massage #" + counter++;
                        channel.writeAndFlush(msg);
                        System.out.println(" Sent : " + msg);
                        TimeUnit.SECONDS.sleep(3); // Пауза 3 секунди між повідомленнями
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }).start();
            channel.closeFuture().sync();
        } finally {
            group.shutdownGracefully();
        }
    }

    private static class ClientHandler extends SimpleChannelInboundHandler<String> { // Обробник отриманих повідомлень [cite: 11]

        @Override
        protected void channelRead0(ChannelHandlerContext ctx, String msg) {
            System.out.println(" Server response: " + msg);
        }

        @Override
        public void channelActive(ChannelHandlerContext ctx) {
            System.out.println("Connected. Send message ");
        }

        @Override
        public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
            System.err.println(" Error: " + cause.getMessage());
            ctx.close();
        }
    }

    public static void main(String[] args) throws InterruptedException {

        new NettyTCPClient("localhost", 9000).start();
    }
}