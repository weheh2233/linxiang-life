package com.hmdp.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.springframework.amqp.core.*;
import org.springframework.amqp.support.converter.Jackson2JsonMessageConverter;
import org.springframework.amqp.support.converter.MessageConverter;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class RabbitConfig {

    public static final String SECKILL_ORDER_QUEUE = "seckill.order.queue";
    public static final String SECKILL_EXCHANGE = "seckill.exchange";
    public static final String SECKILL_BINDING_KEY = "seckill.order";
    //死信
    public static final String SECKILL_DEAD_KEY = "seckill.dead";
    public static final String SECKILL_DLX_EXCHANGE = "seckill.dlx_exchange";
    public static final String SECKILL_DLX_QUEUE = "seckill.dlx.queue";


    @Bean
    public Queue seckillOrderQueue() {
        return QueueBuilder.durable(SECKILL_ORDER_QUEUE)
                .deadLetterExchange(SECKILL_DLX_EXCHANGE)
                .deadLetterRoutingKey(SECKILL_DEAD_KEY)
                .build();
    }

    @Bean
    public Exchange seckillExchange() {
        return new DirectExchange(SECKILL_EXCHANGE);
    }

    @Bean
    public Binding BindSeckillOrderQueue(){
        return BindingBuilder.bind(seckillOrderQueue()).to(seckillExchange()).with(SECKILL_BINDING_KEY).noargs();
    }

    @Bean
    public Queue SeckillDlxQueue(){
        return QueueBuilder.durable(SECKILL_DLX_QUEUE).build();
    }

    @Bean
    public Exchange SeckillDlxExchange() {
        return new DirectExchange(SECKILL_DLX_EXCHANGE);
    }

    @Bean
    public Binding SeckillDlxQueueBinding(){
        return BindingBuilder.bind(SeckillDlxQueue()).to(SeckillDlxExchange()).with(SECKILL_DEAD_KEY).noargs();
    }


    @Bean
    public MessageConverter jsonMessageConverter() {
        ObjectMapper mapper = new ObjectMapper();
        mapper.registerModule(new JavaTimeModule());
        return new Jackson2JsonMessageConverter(mapper);
    }
}
