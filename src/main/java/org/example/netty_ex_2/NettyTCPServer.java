package org.example.netty_ex_2;

import io.netty.bootstrap.ServerBootstrap;
import io.netty.channel.*;
import io.netty.channel.group.ChannelGroup;
import io.netty.channel.group.DefaultChannelGroup;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.handler.codec.string.StringDecoder;
import io.netty.handler.codec.string.StringEncoder;
import io.netty.handler.codec.LineBasedFrameDecoder; // NEW IMPORT
import io.netty.util.concurrent.GlobalEventExecutor;

public class NettyTCPServer {
    private final int port = 9000;
    private static final ChannelGroup channels = new DefaultChannelGroup(GlobalEventExecutor.INSTANCE);

    public void start() throws InterruptedException {
        EventLoopGroup bossGroup = new NioEventLoopGroup();
        EventLoopGroup workerGroup = new NioEventLoopGroup();

        try {
            ServerBootstrap b = new ServerBootstrap();
            b.group(bossGroup, workerGroup)
                    .channel(NioServerSocketChannel.class)
                    .childHandler(new ChannelInitializer<SocketChannel>() {
                        @Override
                        protected void initChannel(SocketChannel ch) {
                            ChannelPipeline pipeline = ch.pipeline();
                            pipeline.addLast(new LineBasedFrameDecoder(8192));
                            pipeline.addLast(new StringDecoder());
                            pipeline.addLast(new StringEncoder());
                            pipeline.addLast(new ChatServerHandler());
                        }
                    });

            System.out.println("Netty TCP Chat Server started on port " + port);
            ChannelFuture f = b.bind(port).sync();
            f.channel().closeFuture().sync();
        } finally {
            workerGroup.shutdownGracefully();
            bossGroup.shutdownGracefully();
        }
    }

    private static class ChatServerHandler extends SimpleChannelInboundHandler<String> {

        @Override
        public void channelActive(ChannelHandlerContext ctx) {
            Channel incoming = ctx.channel();
            channels.add(incoming);
            String msg = "[Server] " + incoming.remoteAddress() + " joined the chat.\n";
            channels.writeAndFlush(msg);
            System.out.println("New connection: " + incoming.remoteAddress());
        }

        @Override
        public void channelInactive(ChannelHandlerContext ctx) {
            Channel incoming = ctx.channel();
            channels.remove(incoming);
            String msg = "[Server] " + incoming.remoteAddress() + " left the chat.\n";
            channels.writeAndFlush(msg);
            System.out.println("Disconnection: " + incoming.remoteAddress());
        }

        @Override
        protected void channelRead0(ChannelHandlerContext ctx, String msg) {
            Channel incoming = ctx.channel();
            String sender = incoming.remoteAddress().toString();
            System.out.println("Received from " + sender + ": " + msg);


            for (Channel channel : channels) {
                if (channel != incoming) {
                    channel.writeAndFlush("[" + sender + "] " + msg + "\n");
                } else {
                    channel.writeAndFlush("You sent : " + msg + "\n");
                }
            }
        }

        @Override
        public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
            cause.printStackTrace();
            ctx.close();
        }
    }

    public static void main(String[] args) throws InterruptedException {
        new NettyTCPServer().start();
    }
}