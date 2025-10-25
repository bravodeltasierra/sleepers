package com.brooks.sleepers.controllers; import com.brooks.sleepers.models.Event; import com.brooks.sleepers.services.EventService;
import org.springframework.web.bind.annotation.*;

import java.util.List;

import java.io.IOException;
import java.util.List;

@RestController
@RequestMapping("/api/events")
public class EventController {

    private final EventService eventService;

    public EventController(EventService eventService) {
        this.eventService = eventService;
    }

    @PostMapping
    public String writeEvents(@RequestBody List<Event> events) throws IOException {
        eventService.writeEvents(events);
        return "Written " + events.size() + " events to Iceberg";
    }

    @GetMapping
    public List<Event> getAllEvents() throws IOException {
        return eventService.readAllEvents();
    }
}