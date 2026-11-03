package com.hmdp.exception;

/**
 * 重复下单异常：由数据库唯一索引 uk_user_voucher 兜底拦截。
 *
 * <p>出现该异常说明同一用户对同一张券已经下过单，属于幂等场景，
 * 消费端捕获后应直接确认消息，而不是当作失败重试。</p>
 */
public class DuplicateOrderException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    private final Long userId;
    private final Long voucherId;

    public DuplicateOrderException(Long userId, Long voucherId) {
        super("用户 " + userId + " 已购买过优惠券 " + voucherId + "，重复请求已被唯一索引拦截");
        this.userId = userId;
        this.voucherId = voucherId;
    }

    public Long getUserId() {
        return userId;
    }

    public Long getVoucherId() {
        return voucherId;
    }
}
