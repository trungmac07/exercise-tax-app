package com.exercise3.demo.controller;

import com.exercise3.audit.annotation.Auditable;
import com.exercise3.demo.dto.EventDto.PersonCreateEventDto;
import com.exercise3.demo.dto.EventDto.PersonDeleteEventDto;
import com.exercise3.demo.dto.EventDto.PersonUpdateEventDto;
import com.exercise3.demo.dto.Request.CreatePersonRequestDto;
import com.exercise3.demo.dto.Request.PersonFilterDto;
import com.exercise3.demo.dto.Request.PersonUpdateRequestDto;
import com.exercise3.demo.dto.Response.PersonResponseDto;
import com.exercise3.demo.entity.Person;
import com.exercise3.demo.mapper.PersonMapper;
import com.exercise3.demo.service.PersonService;
import com.exercise3.shared.dto.EventDto.AsyncEventResponse;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.time.LocalDateTime;
import java.util.List;

@RestController
@RequestMapping("/api/v1/people")
public class PersonController
{
    @Autowired
    private final PersonService personService;

    Logger logger = LoggerFactory.getLogger(PersonController.class);


    public PersonController(PersonService personService)
    {
        this.personService = personService;
    }

    @Auditable
    @PostMapping
    public ResponseEntity<PersonResponseDto> createPerson(@RequestBody CreatePersonRequestDto person)
    {
        logger.info("Creating new person with tax number: {}", person.getTaxNumber());
        try {
            PersonResponseDto newPersonDto = personService.createPerson(person);
            logger.info("Successfully created person with ID: {} and tax number: {}", 
                       newPersonDto.getId(), newPersonDto.getTaxNumber());
            return ResponseEntity.ok(newPersonDto);
        } catch (Exception e) {
            logger.error("Failed to create person with tax number: {} - Error: {}", 
                        person.getTaxNumber(), e.getMessage(), e);
            throw e;
        }
    }

    @Auditable
    @GetMapping
    public ResponseEntity<List<PersonResponseDto>> getAllPeople(
            @RequestParam(required = false) Integer ageGreaterThan,
            @RequestParam(required = false) Integer ageLessThan,
            @RequestParam(required = false) Integer ageEqualTo,
            @RequestParam(required = false) String nameStartsWith,
            @RequestParam(required = false) String nameEndsWith)
    {
        logger.info("Retrieving all people with filters - ageGreaterThan: {}, ageLessThan: {}, ageEqualTo: {}, nameStartsWith: {}, nameEndsWith: {}", 
                   ageGreaterThan, ageLessThan, ageEqualTo, nameStartsWith, nameEndsWith);
        
        try {
            PersonFilterDto filters = new PersonFilterDto();
            filters.setNameStartsWith(nameStartsWith);
            filters.setNameEndsWith(nameEndsWith);
            filters.setAgeGreaterThan(ageGreaterThan);
            filters.setAgeLessThan(ageLessThan);
            filters.setAgeEqualTo(ageEqualTo);

            List<Person> people = personService.findPersonsWithFilters(filters);
            List<PersonResponseDto> response = people.stream().map(PersonMapper::toPersonResponseDto).toList();
            
            logger.info("Successfully retrieved {} people", response.size());
            return ResponseEntity.ok(response);
        } catch (Exception e) {
            logger.error("Failed to retrieve people with filters - Error: {}", e.getMessage(), e);
            throw e;
        }
    }

    @Auditable
    @GetMapping("/{id}")
    public ResponseEntity<PersonResponseDto> getPersonById(@PathVariable Long id)
    {
        logger.info("Retrieving person by ID: {}", id);
        try
        {
            return personService.getPersonById(id)
                    .map(person -> {
                        logger.info("Successfully retrieved person with ID: {} and tax number: {}", 
                                   person.getId(), person.getTaxNumber());
                        return ResponseEntity.ok(person);
                    })
                    .orElseGet(() -> {
                        logger.warn("Person not found with ID: {}", id);
                        return ResponseEntity.notFound().build();
                    });
        } catch (Exception e)
        {
            logger.error("Failed to retrieve person with ID: {} - Error: {}", id, e.getMessage(), e);
            throw e;
        }
    }

    @Auditable
    @PutMapping("/{id}")
    public ResponseEntity<PersonResponseDto> updatePersonById(@PathVariable Long id, @RequestBody PersonUpdateRequestDto personUpdateRequestDto)
    {
        logger.info("Updating person with ID: {} - firstName: {}, lastName: {}, dateOfBirth: {}", 
                   id, personUpdateRequestDto.getFirstName(), personUpdateRequestDto.getLastName(), 
                   personUpdateRequestDto.getDateOfBirth());
        try
        {
            PersonResponseDto updatedPerson = personService.updatePerson(id, personUpdateRequestDto);
            logger.info("Successfully updated person with ID: {} and tax number: {}", 
                       updatedPerson.getId(), updatedPerson.getTaxNumber());
            return ResponseEntity.ok(updatedPerson);
        } catch (Exception e)
        {
            logger.error("Failed to update person with ID: {} - Error: {}", id, e.getMessage(), e);
            throw e;
        }
    }

    @Auditable
    @GetMapping("/tax/{taxNumber}")
    public ResponseEntity<PersonResponseDto> getPersonByTaxNumber(@PathVariable String taxNumber)
    {
        logger.info("Retrieving person by tax number: {}", taxNumber);
        try
        {
            return personService.getPersonByTaxNumber(taxNumber)
                    .map(person -> {
                        logger.info("Successfully retrieved person with tax number: {} and ID: {}", 
                                   taxNumber, person.getId());
                        return ResponseEntity.ok(person);
                    })
                    .orElseGet(() -> {
                        logger.warn("Person not found with tax number: {}", taxNumber);
                        return ResponseEntity.notFound().build();
                    });
        } catch (Exception e)
        {
            logger.error("Failed to retrieve person with tax number: {} - Error: {}", taxNumber, e.getMessage(), e);
            throw e;
        }
    }

    @Auditable
    @DeleteMapping("/{id}")
    public ResponseEntity<Void> deletePersonById(@PathVariable Long id)
    {
        logger.info("Deleting person with ID: {}", id);
        try
        {
            personService.deletePerson(id);
            logger.info("Successfully deleted person with ID: {}", id);
            return ResponseEntity.ok().build();
        } catch (Exception e)
        {
            logger.error("Failed to delete person with ID: {} - Error: {}", id, e.getMessage(), e);
            throw e;
        }
    }

    @Auditable
    @PostMapping("/async")
    public ResponseEntity<AsyncEventResponse> asyncCreatePerson(@RequestBody CreatePersonRequestDto dto)
    {
        logger.info("Initiating async person creation with tax number: {}", dto.getTaxNumber());
        try
        {
            PersonCreateEventDto personCreateEventDto = PersonCreateEventDto.builder()
                    .firstName(dto.getFirstName())
                    .lastName(dto.getLastName())
                    .dateOfBirth(dto.getDateOfBirth())
                    .taxNumber(dto.getTaxNumber())
                    .build();
            String eventId = personService.createPersonAsync(personCreateEventDto);

            AsyncEventResponse response = AsyncEventResponse.builder()
                    .eventId(eventId)
                    .message("Person creation initiated")
                    .createdAt(LocalDateTime.now())
                    .build();

            logger.info("Successfully initiated async person creation - Event ID: {}, Tax Number: {}", 
                       eventId, dto.getTaxNumber());
            return ResponseEntity.accepted().body(response);
        }
        catch (Exception e)
        {
            logger.error("Failed to initiate async person creation with tax number: {} - Error: {}", 
                        dto.getTaxNumber(), e.getMessage(), e);
            throw e;
        }
    }

    @Auditable
    @PutMapping("/async/{id}")
    public ResponseEntity<AsyncEventResponse> asyncUpdatePerson(@PathVariable Long id, @RequestBody PersonUpdateRequestDto dto)
    {
        logger.info("Initiating async person update for ID: {} - firstName: {}, lastName: {}, dateOfBirth: {}", 
                   id, dto.getFirstName(), dto.getLastName(), dto.getDateOfBirth());
        try
        {
            PersonUpdateEventDto personUpdateEventDto = PersonUpdateEventDto.builder().id(id)
                    .firstName(dto.getFirstName())
                    .lastName(dto.getLastName())
                    .dateOfBirth(dto.getDateOfBirth())
                    .build();

            String eventId = personService.updatePersonAsync(personUpdateEventDto);

            AsyncEventResponse response = AsyncEventResponse.builder()
                    .eventId(eventId)
                    .message("Person update initiated")
                    .createdAt(LocalDateTime.now()).build();

            logger.info("Successfully initiated async person update - Event ID: {}, Person ID: {}", 
                       eventId, id);
            return ResponseEntity.accepted().body(response);
        } catch (Exception e)
        {
            logger.error("Failed to initiate async person update for ID: {} - Error: {}", 
                        id, e.getMessage(), e);
            throw e;
        }
    }

    @Auditable
    @DeleteMapping("/async/{id}")
    public ResponseEntity<AsyncEventResponse> asyncDeletePersonById(@PathVariable Long id)
    {
        logger.info("Initiating async person deletion for ID: {}", id);
        try
        {
            PersonDeleteEventDto dto = new PersonDeleteEventDto();
            dto.setId(id);
            String eventId = personService.deletePersonAsync(dto);

            AsyncEventResponse response = AsyncEventResponse.builder()
                    .eventId(eventId)
                    .message("Person deletion initiated")
                    .createdAt(LocalDateTime.now()).build();

            logger.info("Successfully initiated async person deletion - Event ID: {}, Person ID: {}", 
                       eventId, id);
            return ResponseEntity.accepted().body(response);
        }
        catch (Exception e)
        {
            logger.error("Failed to initiate async person deletion for ID: {} - Error: {}", 
                        id, e.getMessage(), e);
            throw e;
        }
    }


}
