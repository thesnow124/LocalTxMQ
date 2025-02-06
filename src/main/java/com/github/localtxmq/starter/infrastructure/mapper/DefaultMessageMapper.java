package com.github.localtxmq.starter.infrastructure.mapper;

import com.github.localtxmq.starter.infrastructure.entity.MessageRecordEntity;
import lombok.RequiredArgsConstructor;
import org.apache.commons.collections.CollectionUtils;
import org.springframework.jdbc.core.BeanPropertyRowMapper;
import org.springframework.jdbc.core.namedparam.BeanPropertySqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.jdbc.core.namedparam.SqlParameterSource;
import org.springframework.jdbc.support.GeneratedKeyHolder;
import org.springframework.jdbc.support.KeyHolder;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.Objects;

/**
 * @author gaoshuanglong
 */
@Component
@RequiredArgsConstructor
public class DefaultMessageMapper {

    private final NamedParameterJdbcTemplate jdbcTemplate;

    private static final String SQL_INSERT = "insert into message_record " +
            "(message_type, model, topic, tags, msg_id,msg_key, body,status,error_msg, current_retry_times,max_retry_times, create_time)" +
            " values " +
            "(:messageType, :model, :topic, :tags,:msgId,:msgKey, :body,:status,:errorMsg,:currentRetryTimes, :maxRetryTimes, :createTime)";

    private static final String SQL_UPDATE = "update message_record set " +
            " message_type = :messageType," +
            " model = :model," +
            " topic = :topic," +
            " tags = :tags," +
            " msg_key = :msgKey," +
            " body = :body," +
            " max_retry_times = :maxRetryTimes," +
            " current_retry_times = :currentRetryTimes," +
            " msg_id = :msgId," +
            " status = :status" +
            " where id = :id";

    private static final String SQL_RETRYING = "select * from message_record " +
            " where status = :status and message_type= : messageType and current_retry_times <= max_retry_times";
    private static final String SQL_SELECT_BY_ID = "select * from message_record  where  id=:id";


    public long save(MessageRecordEntity entity) {
        SqlParameterSource ps = new BeanPropertySqlParameterSource(entity);
        KeyHolder keyHolder = new GeneratedKeyHolder();
        jdbcTemplate.update(SQL_INSERT, ps, keyHolder);
        return Objects.requireNonNull(keyHolder.getKey()).longValue();
    }

    public int update(MessageRecordEntity entity) {
        SqlParameterSource ps = new BeanPropertySqlParameterSource(entity);
        return jdbcTemplate.update(SQL_UPDATE, ps);
    }


    public List<MessageRecordEntity> selectRetrying(MessageRecordEntity entity) {
        SqlParameterSource ps = new BeanPropertySqlParameterSource(entity);
        return jdbcTemplate.query(SQL_RETRYING, ps, new BeanPropertyRowMapper<>(MessageRecordEntity.class));
    }

    public MessageRecordEntity selectById(Long id) {
        MessageRecordEntity messageRecordEntity = new MessageRecordEntity();
        messageRecordEntity.setId(id);
        SqlParameterSource ps = new BeanPropertySqlParameterSource(messageRecordEntity);
        List<MessageRecordEntity> list = jdbcTemplate.query(SQL_SELECT_BY_ID, ps, new BeanPropertyRowMapper<>(MessageRecordEntity.class));
        if (CollectionUtils.isEmpty(list)) {
            return null;
        }
        return list.stream()
                .findFirst()
                .orElse(null);
    }

}
