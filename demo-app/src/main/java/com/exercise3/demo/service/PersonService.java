package com.exercise3.demo.service;

import com.exercise3.demo.config.KafkaConfig;
import com.exercise3.demo.dto.EventDto.PersonCreateEventDto;
import com.exercise3.demo.dto.EventDto.PersonDeleteEventDto;
import com.exercise3.demo.dto.EventDto.PersonUpdateEventDto;
import com.exercise3.demo.dto.Request.CreatePersonRequestDto;
import com.exercise3.demo.dto.Request.PersonFilterDto;
import com.exercise3.demo.dto.Request.PersonUpdateRequestDto;
import com.exercise3.demo.dto.Response.PersonResponseDto;
import com.exercise3.demo.entity.Person;
import com.exercise3.demo.mapper.PersonMapper;
import com.exercise3.demo.repository.PersonRepository;
import com.exercise3.demo.repository.Specification.PersonSpecification;
import com.exercise3.shared.dto.EventDto.TaxCalculationDto;
import jakarta.persistence.EntityExistsException;
import jakarta.persistence.EntityNotFoundException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.jpa.domain.Specification;
import org.springframework.stereotype.Service;

import java.util.List;
import java.util.Optional;

@Service
public class PersonService
{
    private final String personEventTopic = KafkaConfig.PERSON_EVENT_TOPIC;
    Logger logger = LoggerFactory.getLogger(PersonService.class);
    @Autowired
    private PersonRepository personRepository;
    @Autowired
    private PersonEventService personEventService;

    public PersonResponseDto createPerson(CreatePersonRequestDto createPersonRequestDto)
    {
        logger.info("Creating person with tax number: {}", createPersonRequestDto.getTaxNumber());
        
        if (personRepository.existsByTaxNumber(createPersonRequestDto.getTaxNumber()))
        {
            logger.warn("Person creation failed - Tax number already exists: {}", createPersonRequestDto.getTaxNumber());
            throw new EntityExistsException("Tax number already exists");
        }
        
        Person person = PersonMapper.toPerson(createPersonRequestDto);
        Person savedPerson = this.personRepository.save(person);
        logger.info("Successfully created person with ID: {} and tax number: {}", 
                   savedPerson.getId(), savedPerson.getTaxNumber());
        return PersonMapper.toPersonResponseDto(savedPerson);
    }

    public Optional<PersonResponseDto> getPersonById(Long id)
    {
        logger.debug("Retrieving person by ID: {}", id);
        Optional<Person> personOpt = this.personRepository.findById(id);
        if (personOpt.isPresent()) {
            logger.debug("Found person with ID: {} and tax number: {}", id, personOpt.get().getTaxNumber());
        } else {
            logger.debug("Person not found with ID: {}", id);
        }
        return personOpt.map(PersonMapper::toPersonResponseDto);
    }

    public Optional<PersonResponseDto> getPersonByTaxNumber(String taxNumber)
    {
        logger.debug("Retrieving person by tax number: {}", taxNumber);
        Optional<Person> personOpt = this.personRepository.findByTaxNumber(taxNumber);
        
        if (personOpt.isPresent()) {
            logger.debug("Found person with tax number: {} and ID: {}", taxNumber, personOpt.get().getId());
        } else {
            logger.debug("Person not found with tax number: {}", taxNumber);
        }
        return personOpt.map(PersonMapper::toPersonResponseDto);
    }

    public PersonResponseDto updatePerson(Long id, PersonUpdateRequestDto personUpdateRequestDto)
    {
        logger.info("Updating person with ID: {} - firstName: {}, lastName: {}, dateOfBirth: {}", 
                   id, personUpdateRequestDto.getFirstName(), personUpdateRequestDto.getLastName(), 
                   personUpdateRequestDto.getDateOfBirth());
        
        Person person = this.personRepository.findById(id).orElseThrow(() -> {
            logger.warn("Person update failed - Person not found with ID: {}", id);
            return new EntityNotFoundException("User not found");
        });

        if (personUpdateRequestDto.getFirstName() != null && !personUpdateRequestDto.getFirstName().isEmpty())
            person.setFirstName(personUpdateRequestDto.getFirstName());
        if (personUpdateRequestDto.getLastName() != null && !personUpdateRequestDto.getLastName().isEmpty())
            person.setLastName(personUpdateRequestDto.getLastName());
        if (personUpdateRequestDto.getDateOfBirth() != null)
            person.setDateOfBirth(personUpdateRequestDto.getDateOfBirth());
        this.personRepository.save(person);
        
        logger.info("Successfully updated person with ID: {} and tax number: {}", 
                   person.getId(), person.getTaxNumber());
        return PersonMapper.toPersonResponseDto(person);
    }


    public List<PersonResponseDto> getAllPeople()
    {
        logger.debug("Retrieving all people");
        List<Person> people = this.personRepository.findAll();
        logger.debug("Found {} people in database", people.size());
        return people.stream().map(PersonMapper::toPersonResponseDto).toList();
    }

    public void deletePerson(Long id)
    {
        logger.info("Deleting person with ID: {}", id);
        if (!this.personRepository.existsById(id))
        {
            logger.warn("Person deletion failed - Person not found with ID: {}", id);
            throw new EntityNotFoundException("User not found");
        }
        this.personRepository.deleteById(id);
        logger.info("Successfully deleted person with ID: {}", id);
    }

    public List<Person> findPersonsWithFilters(PersonFilterDto filters)
    {
        logger.debug("Finding persons with filters - ageGreaterThan: {}, ageLessThan: {}, ageEqualTo: {}, nameStartsWith: {}, nameEndsWith: {}", 
                   filters.getAgeGreaterThan(), filters.getAgeLessThan(), filters.getAgeEqualTo(), 
                   filters.getNameStartsWith(), filters.getNameEndsWith());
        
        Specification<Person> specification = Specification.where(buildAgeSpecifications(filters).and(buildNameSpecifications(filters)));
        List<Person> results = personRepository.findAll(specification);
        
        logger.debug("Found {} persons matching the specified filters", results.size());
        return results;
    }

    private Specification<Person> buildAgeSpecifications(PersonFilterDto filters)
    {
        return Specification.where(
                        PersonSpecification.ageGreaterThan(filters.getAgeGreaterThan()))
                .and(PersonSpecification.ageLessThan(filters.getAgeLessThan()))
                .and(PersonSpecification.ageEqualTo(filters.getAgeEqualTo())
                );
    }

    private Specification<Person> buildNameSpecifications(PersonFilterDto filters)
    {
        return Specification.where(
                PersonSpecification.nameStartsWith(filters.getNameStartsWith())
                        .and(PersonSpecification.nameEndsWith(filters.getNameEndsWith()))
        );
    }

    public PersonResponseDto updatePersonDebt(TaxCalculationDto dto)
    {
        logger.info("Updating person debt for tax number: {} with amount: {}", 
                   dto.getTaxNumber(), dto.getTaxAmount());
        
        Person person = this.personRepository.findByTaxNumber(dto.getTaxNumber()).orElseThrow(() -> {
            logger.warn("Person debt update failed - Person not found with tax number: {}", dto.getTaxNumber());
            return new EntityNotFoundException("User not found");
        });

        double oldDebt = person.getTaxDebt();
        person.setTaxDebt(person.getTaxDebt() + dto.getTaxAmount());
        this.personRepository.save(person);
        
        logger.info("Successfully updated person debt - Tax number: {}, Old debt: {}, Added amount: {}, New debt: {}", 
                   dto.getTaxNumber(), oldDebt, dto.getTaxAmount(), person.getTaxDebt());
        return PersonMapper.toPersonResponseDto(person);
    }

    // Async services

    public String createPersonAsync(PersonCreateEventDto personCreateEventDto)
    {
        logger.info("Publishing async person creation event for tax number: {}", personCreateEventDto.getTaxNumber());
        String eventId = personEventService.publishPersonCreated(personCreateEventDto);
        logger.info("Successfully published async person creation event - Event ID: {}, Tax Number: {}", 
                   eventId, personCreateEventDto.getTaxNumber());
        return eventId;
    }

    public String updatePersonAsync(PersonUpdateEventDto personUpdateEventDto)
    {
        logger.info("Publishing async person update event for ID: {}", personUpdateEventDto.getId());
        String eventId = personEventService.publishPersonUpdated(personUpdateEventDto);
        logger.info("Successfully published async person update event - Event ID: {}, Person ID: {}", 
                   eventId, personUpdateEventDto.getId());
        return eventId;
    }

    public String deletePersonAsync(PersonDeleteEventDto personDeleteEventDto)
    {
        logger.info("Publishing async person deletion event for ID: {}", personDeleteEventDto.getId());
        String eventId = personEventService.publishPersonDeleted(personDeleteEventDto);
        logger.info("Successfully published async person deletion event - Event ID: {}, Person ID: {}", 
                   eventId, personDeleteEventDto.getId());
        return eventId;
    }

}
