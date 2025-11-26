package com.dftp.Repository;

import java.util.Optional;

import org.springframework.data.mongodb.repository.MongoRepository;
import org.springframework.stereotype.Repository;

import com.dftp.Document.RawOrderDocument;

@Repository
public interface RawOrderRepository extends MongoRepository<RawOrderDocument, String> {

    Optional<RawOrderDocument> findByChecksum(String checksum);

}
