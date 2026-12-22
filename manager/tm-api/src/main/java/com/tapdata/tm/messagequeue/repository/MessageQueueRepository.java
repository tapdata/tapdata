/**
 * @title: MessageQueueRepository
 * @description:
 * @author lk
 * @date 2021/9/7
 */
package com.tapdata.tm.messagequeue.repository;

import com.mongodb.client.result.DeleteResult;
import com.tapdata.tm.base.reporitory.BaseRepository;
import com.tapdata.tm.messagequeue.MessageQueue;
import org.bson.types.ObjectId;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.data.mongodb.core.query.Update;
import org.springframework.stereotype.Repository;
import org.springframework.util.Assert;

import java.util.Date;

@Repository
public class MessageQueueRepository extends BaseRepository<MessageQueue, ObjectId> {

	public MessageQueueRepository(MongoTemplate mongoOperations) {
		super(MessageQueue.class, mongoOperations);
	}


	public void save(MessageQueue entity) {
		Assert.notNull(entity, "Entity must not be null!");

		Date now = new Date();
		if (entityInformation.isNew(entity)) {
			if (entity.getCreateAt() == null) {
				entity.setCreateAt(now);
			}
			if (entity.getLastUpdAt() == null) {
				entity.setLastUpdAt(entity.getCreateAt());
			}
			mongoOperations.insert(entity, entityInformation.getCollectionName());
		}else {
			entity.setLastUpdAt(now);
			Query query = getIdQuery(entity.getId());

			Update update = buildUpdateSet(entity);

			update(query, update);
		}
	}

	/**
	 * Atomically claim (delete) a single queued message so at most one TM node delivers it.
	 */
	public boolean claimMessage(ObjectId id) {
		if (id == null) {
			return false;
		}
		DeleteResult result = mongoOperations.remove(
				Query.query(Criteria.where("_id").is(id)),
				entityInformation.getJavaType(),
				entityInformation.getCollectionName()
		);
		return result.getDeletedCount() > 0;
	}
}
