package com.exercise3.demo.repository.Specification;

import com.exercise3.demo.entity.Person;
import jakarta.persistence.criteria.Predicate;
import org.springframework.data.jpa.domain.Specification;
import org.springframework.stereotype.Component;

import java.time.LocalDate;

@Component
public class PersonSpecification
{
    public static Specification<Person> ageGreaterThan(Integer age)
    {
        return (root, query, criteriaBuilder) -> {
            if (age == null) return null;

            LocalDate cutoffDate = LocalDate.now().minusYears(age + 1);
            return criteriaBuilder.lessThan(root.get("dateOfBirth"), cutoffDate);
        };
    }

    public static Specification<Person> ageLessThan(Integer age)
    {
        return (root, query, criteriaBuilder) -> {
            if (age == null) return null;

            LocalDate cutoffDate = LocalDate.now().minusYears(age);
            return criteriaBuilder.greaterThan(root.get("dateOfBirth"), cutoffDate);
        };
    }

    public static Specification<Person> ageEqualTo(Integer age)
    {
        return (root, query, criteriaBuilder) -> {
            if (age == null) return null;

            LocalDate startDate = LocalDate.now().minusYears(age + 1);
            LocalDate endDate = LocalDate.now().minusYears(age);

            return criteriaBuilder.and(
                    criteriaBuilder.greaterThan(root.get("dateOfBirth"), startDate),
                    criteriaBuilder.lessThanOrEqualTo(root.get("dateOfBirth"), endDate)
            );
        };
    }

    public static Specification<Person> nameStartsWith(String prefix)
    {
        return (root, query, criteriaBuilder) -> {
            if (prefix == null) return null;

            String pattern = prefix.toLowerCase() + "%";
            Predicate firstNamePredicate = criteriaBuilder.like(
                    criteriaBuilder.lower(root.get("firstName")), pattern);
            Predicate lastNamePredicate = criteriaBuilder.like(
                    criteriaBuilder.lower(root.get("lastName")), pattern);

            return criteriaBuilder.or(firstNamePredicate, lastNamePredicate);
        };
    }

    public static Specification<Person> nameEndsWith(String suffix)
    {
        return (root, query, criteriaBuilder) -> {
            if (suffix == null) return null;

            String pattern = "%" + suffix.toLowerCase();
            Predicate firstNamePredicate = criteriaBuilder.like(
                    criteriaBuilder.lower(root.get("firstName")), pattern);
            Predicate lastNamePredicate = criteriaBuilder.like(
                    criteriaBuilder.lower(root.get("lastName")), pattern);

            return criteriaBuilder.or(firstNamePredicate, lastNamePredicate);
        };
    }

}
