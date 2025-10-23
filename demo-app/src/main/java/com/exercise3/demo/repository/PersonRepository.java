package com.exercise3.demo.repository;

import com.exercise3.demo.entity.Person;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.JpaSpecificationExecutor;
import org.springframework.stereotype.Repository;

import java.util.Optional;

@Repository
public interface PersonRepository extends JpaRepository<Person, Long>, JpaSpecificationExecutor<Person>
{
    public Optional<Person> findByTaxNumber(String taxNumber);

    public boolean existsByTaxNumber(String taxNumber);

}
