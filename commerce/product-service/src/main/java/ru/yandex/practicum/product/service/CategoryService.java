package ru.yandex.practicum.product.service;

import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import ru.yandex.practicum.product.dto.*;
import ru.yandex.practicum.product.entity.Category;
import ru.yandex.practicum.product.exception.NotFoundException;
import ru.yandex.practicum.product.mapper.CatalogMapper;
import ru.yandex.practicum.product.repository.CategoryRepository;

import java.util.List;

@Service
@RequiredArgsConstructor
@Transactional(readOnly = true)
public class CategoryService {

    private final CategoryRepository repository;
    private final CatalogMapper mapper;

    public List<CategoryDto> getAll() {
        return repository.findAll()
                .stream()
                .map(mapper::toDto)
                .toList();
    }

    public CategoryDto getById(Long id) {
        return mapper.toDto(findCategory(id));
    }

    @Transactional
    public CategoryDto create(CreateCategoryRequest request) {
        Category category = new Category();

        category.setName(request.name());
        category.setDescription(request.description());

        return mapper.toDto(repository.save(category));
    }

    public Category findCategory(Long id) {
        return repository.findById(id)
                .orElseThrow(() -> new NotFoundException(
                        "Категория не найдена: " + id
                ));
    }
}