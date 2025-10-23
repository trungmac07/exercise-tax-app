package com.exercise3.demo.entity;

import jakarta.persistence.*;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.LocalDate;

@Entity
@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class Person
{
    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    private String firstName;
    private String lastName;
    private LocalDate dateOfBirth;

    @Builder.Default
    private Double taxDebt = 0.0;

    @Column(nullable = false, unique = true, updatable = false)
    private String taxNumber;

    public void setTaxNumber(String taxNumber)
    {
        if (this.taxNumber != null)
        {
            throw new UnsupportedOperationException("taxNumber is already set");
        }
        this.taxNumber = taxNumber;
    }

}
