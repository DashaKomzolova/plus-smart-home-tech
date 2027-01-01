package ru.yandex.practicum.order.service;

import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import ru.yandex.practicum.order.dto.CreateOrderRequest;
import ru.yandex.practicum.order.dto.OrderDto;
import ru.yandex.practicum.order.dto.OrderItemRequest;
import ru.yandex.practicum.order.entity.Order;
import ru.yandex.practicum.order.exception.NotFoundException;
import ru.yandex.practicum.order.mapper.OrderMapper;
import ru.yandex.practicum.order.repository.OrderRepository;

import java.util.List;

@Service
@RequiredArgsConstructor
@Transactional(readOnly = true)
public class OrderService {

    private final OrderRepository repository;
    private final OrderMapper mapper;

    @Transactional
    public OrderDto create(CreateOrderRequest request) {
        Order order = new Order(request.customerName(), request.customerEmail());

        for (OrderItemRequest item : request.items()) {
            order.addItem(item.productId(), item.productName(), item.quantity(), item.price());
        }

        return mapper.toDto(repository.saveAndFlush(order));
    }

    public List<OrderDto> getAll() {
        return repository.findAll().stream()
                .map(mapper::toDto)
                .toList();
    }

    public OrderDto getById(Long id) {
        return repository.findById(id)
                .map(mapper::toDto)
                .orElseThrow(() -> new NotFoundException("Заказ не найден: " + id));
    }

    public List<OrderDto> getByEmail(String email) {
        return repository.findAllByCustomerEmail(email).stream()
                .map(mapper::toDto)
                .toList();
    }
}
