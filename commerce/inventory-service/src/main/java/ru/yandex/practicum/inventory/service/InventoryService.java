package ru.yandex.practicum.inventory.service;

import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import ru.yandex.practicum.inventory.dto.*;
import ru.yandex.practicum.inventory.entity.Inventory;
import ru.yandex.practicum.inventory.exception.InsufficientStockException;
import ru.yandex.practicum.inventory.exception.NotFoundException;
import ru.yandex.practicum.inventory.mapper.InventoryMapper;
import ru.yandex.practicum.inventory.repository.InventoryRepository;

import java.util.List;

@Service
@RequiredArgsConstructor
@Transactional(readOnly = true)
public class InventoryService {

    private final InventoryRepository repository;
    private final InventoryMapper mapper;

    public List<InventoryDto> getAll() {
        return repository.findAll().stream()
                .map(mapper::toDto)
                .toList();
    }

    public InventoryDto getByProductId(Long productId) {
        return mapper.toDto(findInventory(productId));
    }

    @Transactional
    public InventoryDto create(UpdateInventoryRequest request) {
        if (repository.existsByProductId(request.productId())) {
            throw new IllegalArgumentException("Складская запись для этого товара уже существует");
        }
        Inventory inventory = new Inventory(request.productId(), request.quantity());
        return mapper.toDto(repository.saveAndFlush(inventory));
    }

    @Transactional
    public InventoryDto update(UpdateInventoryRequest request) {
        Inventory inventory = findInventory(request.productId());
        inventory.updateQuantity(request.quantity());
        return mapper.toDto(repository.saveAndFlush(inventory));
    }

    @Transactional
    public ReserveResponse reserve(ReserveRequest request) {
        Inventory inventory = findInventory(request.productId());
        if (request.quantity() > inventory.getAvailableQuantity()) {
            throw new InsufficientStockException("Недостаточно доступного товара для резервирования");
        }

        inventory.reserve(request.quantity());
        repository.saveAndFlush(inventory);
        return new ReserveResponse(true, inventory.getAvailableQuantity(), "Товар зарезервирован");
    }

    private Inventory findInventory(Long productId) {
        return repository.findByProductId(productId)
                .orElseThrow(() -> new NotFoundException("Складская запись не найдена: " + productId));
    }
}
