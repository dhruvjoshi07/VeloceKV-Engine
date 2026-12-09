package com.dhruv.velocecache;

import com.dhruv.velocecache.protocol.RespDecoder;
import com.dhruv.velocecache.server.CommandHandler;
import com.dhruv.velocecache.store.ShardedStore;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.buffer.PooledByteBufAllocator;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelOption;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.epoll.Epoll;
import io.netty.channel.epoll.EpollEventLoopGroup;
import io.netty.channel.epoll.EpollServerSocketChannel;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import picocli.CommandLine;
import picocli.CommandLine.Option;

import java.util.concurrent.Callable;

public class Main implements Callable<Integer> {

    @Option(names = {"-p", "--port"}, description = "Server port (default: 6379)")
    private int port = 6379;

    @Option(names = {"-s", "--shards"}, description = "Number of keyspace shards (default: CPU cores)")
    private int shards = Runtime.getRuntime().availableProcessors();

    @Override
    public Integer call() throws Exception {
        boolean useEpoll = Epoll.isAvailable();
        ShardedStore store = new ShardedStore(shards);

        EventLoopGroup boss = useEpoll ? new EpollEventLoopGroup(1) : new NioEventLoopGroup(1);
        EventLoopGroup workers = useEpoll ? new EpollEventLoopGroup() : new NioEventLoopGroup();

        try {
            ServerBootstrap bootstrap = new ServerBootstrap();
            bootstrap.group(boss, workers)
                    .channel(useEpoll ? EpollServerSocketChannel.class : NioServerSocketChannel.class)
                    .option(ChannelOption.SO_BACKLOG, 4096)
                    .childOption(ChannelOption.TCP_NODELAY, true)
                    .childOption(ChannelOption.ALLOCATOR, PooledByteBufAllocator.DEFAULT)
                    .childHandler(new ChannelInitializer<SocketChannel>() {
                        @Override
                        protected void initChannel(SocketChannel channel) {
                            channel.pipeline()
                                    .addLast(new RespDecoder())
                                    .addLast(new CommandHandler(store));
                        }
                    });

            ChannelFuture future = bootstrap.bind(port).sync();
            System.out.printf("[INFO] VeloceCache (JRedis v0.1) started on port %d | Transport: %s | Shards: %d%n",
                    port, useEpoll ? "Linux-epoll" : "Java-NIO", store.getShardCount());
            future.channel().closeFuture().sync();
        } finally {
            workers.shutdownGracefully();
            boss.shutdownGracefully();
        }
        return 0;
    }

    public static void main(String[] args) {
        int exitCode = new CommandLine(new Main()).execute(args);
        System.exit(exitCode);
    }
}
