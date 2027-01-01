package ru.yandex.practicum.product.service;

import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import ru.yandex.practicum.product.dto.*;
import ru.yandex.practicum.product.entity.Product;
import ru.yandex.practicum.product.exception.NotFoundException;
import ru.yandex.practicum.product.mapper.CatalogMapper;
import ru.yandex.practicum.product.repository.ProductRepository;

import java.util.List;

@Service
@RequiredArgsConstructor
@Transactional(readOnly = true)
public class ProductService {

    private final ProductRepository repository;
    private final CategoryService categoryService;
    private final CatalogMapper mapper;

    public List<ProductDto> getAll() {
        return repository.findAllByActiveTrue()
                .stream()
                .map(mapper::toDto)
                .toList();
    }

    public ProductDto getById(Long id) {
        return mapper.toDto(findProduct(id));
    }

    public List<ProductDto> getByCategory(Long categoryId) {
        categoryService.findCategory(categoryId);

        return repository.findAllByCategoryIdAndActiveTrue(categoryId)
                .stream()
                .map(mapper::toDto)
                .toList();
    }

    public List<ProductDto> search(String query) {
        return repository.findAllByNameContainingIgnoreCaseAndActiveTrue(query)
                .stream()
                .map(mapper::toDto)
                .toList();
    }

    @Transactional
    public ProductDto create(CreateProductRequest request) {
        Product product = new Product();

        product.setName(request.name());
        product.setDescription(request.description());
        product.setPrice(request.price());
        product.setImageUrl(request.imageUrl());
        product.setActive(true);

        if (request.categoryId() != null) {
            product.setCategory(
                    categoryService.findCategory(request.categoryId())
            );
        }

        return mapper.toDto(repository.save(product));
    }

    @Transactional
    public ProductDto update(Long id, UpdateProductRequest request) {
        Product product = findProduct(id);

        if (request.name() != null) {
            product.setName(request.name());
        }

        if (request.description() != null) {
            product.setDescription(request.description());
        }

        if (request.price() != null) {
            product.setPrice(request.price());
        }

        if (request.categoryId() != null) {
            product.setCategory(
                    categoryService.findCategory(request.categoryId())
            );
        }

        if (request.imageUrl() != null) {
            product.setImageUrl(request.imageUrl());
        }

        if (request.active() != null) {
            product.setActive(request.active());
        }

        return mapper.toDto(repository.save(product));
    }

    private Product findProduct(Long id) {
        return repository.findById(id)
                .orElseThrow(() -> new NotFoundException(
                        "Товар не найден: " + id
                ));
    }
}