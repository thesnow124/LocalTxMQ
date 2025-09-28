package com.github.localtxmq.starter.repository;

import com.github.localtxmq.core.domain.enums.EnumMessageSendModel;
import com.github.localtxmq.core.domain.enums.EnumMessageStatus;
import com.github.localtxmq.core.domain.enums.MessageType;
import com.github.localtxmq.core.domain.model.MessageRecord;
import com.github.localtxmq.core.domain.repository.MessageRecordRepository;
import com.github.localtxmq.core.transport.TransportSpec;
import com.github.localtxmq.starter.config.LocalTxmqProperties;
import lombok.RequiredArgsConstructor;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.jdbc.support.GeneratedKeyHolder;
import org.springframework.jdbc.support.KeyHolder;

import java.time.LocalDateTime;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

@RequiredArgsConstructor
public class DefaultMessageRecordJdbcRepository implements MessageRecordRepository {

    private final NamedParameterJdbcTemplate jdbcTemplate;
    private final LocalTxmqProperties properties;

    private String table() { return properties.getTableName(); }

    @Override
    public long save(MessageRecord record) {
        String sql = "INSERT INTO " + table() + " (message_type, model, topic, tags, msg_id, msg_key, body, status, error_msg, current_retry_times, max_retry_times, create_time, update_time) " +
                "VALUES (:messageType, :model, :topic, :tags, :msgId, :msgKey, :body, :status, :errorMsg, :currentRetryTimes, :maxRetryTimes, :createTime, :updateTime)";
        if (record.getCreateTime() == null) record.setCreateTime(LocalDateTime.now());
        if (record.getUpdateTime() == null) record.setUpdateTime(LocalDateTime.now());
        MapSqlParameterSource ps = new MapSqlParameterSource()
                .addValue("messageType", record.getMessageType() == null ? null : record.getMessageType().getCode())
                .addValue("model", record.getModel() == null ? "" : record.getModel().getCode())
                .addValue("topic", record.getSpec() == null ? null : record.getSpec().getDestination())
                .addValue("tags", record.getSpec() == null ? null : record.getSpec().getRouteKey())
                .addValue("msgId", record.getMsgId())
                .addValue("msgKey", record.getMsgKey())
                .addValue("body", record.getBody())
                .addValue("status", record.getStatus() == null ? null : record.getStatus().getCode())
                .addValue("errorMsg", record.getErrorMsg())
                .addValue("currentRetryTimes", record.getCurrentRetryTimes())
                .addValue("maxRetryTimes", record.getMaxRetryTimes())
                .addValue("createTime", record.getCreateTime())
                .addValue("updateTime", record.getUpdateTime());
        KeyHolder keyHolder = new GeneratedKeyHolder();
        jdbcTemplate.update(sql, ps, keyHolder);
        return Objects.requireNonNull(keyHolder.getKey()).longValue();
    }

    @Override
    public long update(MessageRecord record) {
        String sql = "UPDATE " + table() + " SET " +
                " message_type = :messageType, " +
                " model = :model, " +
                " topic = :topic, " +
                " tags = :tags, " +
                " msg_key = :msgKey, " +
                " body = :body, " +
                " max_retry_times = :maxRetryTimes, " +
                " current_retry_times = :currentRetryTimes, " +
                " msg_id = :msgId, " +
                " status = :status, " +
                " error_msg = :errorMsg, " +
                " update_time = :updateTime " +
                " WHERE id = :id";
        record.setUpdateTime(LocalDateTime.now());
        MapSqlParameterSource ps = new MapSqlParameterSource()
                .addValue("messageType", record.getMessageType() == null ? null : record.getMessageType().getCode())
                .addValue("model", record.getModel() == null ? "" : record.getModel().getCode())
                .addValue("topic", record.getSpec() == null ? null : record.getSpec().getDestination())
                .addValue("tags", record.getSpec() == null ? null : record.getSpec().getRouteKey())
                .addValue("msgKey", record.getMsgKey())
                .addValue("body", record.getBody())
                .addValue("maxRetryTimes", record.getMaxRetryTimes())
                .addValue("currentRetryTimes", record.getCurrentRetryTimes())
                .addValue("msgId", record.getMsgId())
                .addValue("status", record.getStatus() == null ? null : record.getStatus().getCode())
                .addValue("errorMsg", record.getErrorMsg())
                .addValue("updateTime", record.getUpdateTime())
                .addValue("id", record.getId());
        return jdbcTemplate.update(sql, ps);
    }

    @Override
    public List<MessageRecord> selectRetrying(EnumMessageStatus status, MessageType type) {
        String sql = "SELECT * FROM " + table() + " WHERE status = :status AND message_type = :messageType AND current_retry_times <= max_retry_times";
        Map<String, Object> params = new HashMap<>();
        params.put("status", status.getCode());
        params.put("messageType", type.getCode());
        return jdbcTemplate.query(sql, params, rowMapper());
    }

    @Override
    public MessageRecord selectById(Long id) {
        String sql = "SELECT * FROM " + table() + " WHERE id = :id";
        Map<String, Object> params = new HashMap<>();
        params.put("id", id);
        List<MessageRecord> list = jdbcTemplate.query(sql, params, rowMapper());
        if (list.isEmpty()) return null;
        return list.get(0);
    }

    private static RowMapper<MessageRecord> rowMapper() {
        return (rs, rowNum) -> {
            MessageRecord r = new MessageRecord();
            String mt = rs.getString("message_type");
            String model = rs.getString("model");
            int status = rs.getInt("status");
            String topic = rs.getString("topic");
            String tags = rs.getString("tags");

            r.setId(rs.getLong("id"));
            r.setMessageType(MessageType.ofCode(mt));
            r.setModel(EnumMessageSendModel.ofCode(model));
            r.setStatus(EnumMessageStatus.ofCode(status));
            // TransportSpec from DB
            r.setSpec(new TransportSpec() {
                @Override public String getDestination() { return topic; }
                @Override public String getRouteKey() { return tags; }
            });
            r.setMsgId(rs.getString("msg_id"));
            r.setMsgKey(rs.getString("msg_key"));
            r.setBody(rs.getString("body"));
            r.setErrorMsg(rs.getString("error_msg"));
            r.setMaxRetryTimes(rs.getInt("max_retry_times"));
            r.setCurrentRetryTimes(rs.getInt("current_retry_times"));
            r.setCreateTime(rs.getTimestamp("create_time").toLocalDateTime());
            r.setUpdateTime(rs.getTimestamp("update_time").toLocalDateTime());
            return r;
        };
    }
}
