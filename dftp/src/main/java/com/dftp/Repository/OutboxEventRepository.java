package com.dftp.Repository;
import org.springframework.data.mongodb.repository.MongoRepository;
import org.springframework.stereotype.Repository;

import com.dftp.Document.OutboxEventDocument;

@Repository
public interface OutboxEventRepository extends MongoRepository<OutboxEventDocument, String> {
}
