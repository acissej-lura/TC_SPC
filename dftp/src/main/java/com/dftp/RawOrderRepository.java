package com.dftp;

import com.dftp.RawOrderDocument;
import org.springframework.data.mongodb.repository.MongoRepository;
import org.springframework.stereotype.Repository;

import java.util.Optional;

@Repository
public interface RawOrderRepository extends MongoRepository<RawOrderDocument, String> {

    Optional<RawOrderDocument> findByChecksum(String checksum);

}
