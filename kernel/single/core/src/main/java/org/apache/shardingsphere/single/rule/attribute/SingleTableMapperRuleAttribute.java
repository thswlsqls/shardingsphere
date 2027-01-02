/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.shardingsphere.single.rule.attribute;

import com.cedarsoftware.util.CaseInsensitiveMap;
import com.cedarsoftware.util.CaseInsensitiveSet;
import org.apache.shardingsphere.infra.datanode.DataNode;
import org.apache.shardingsphere.infra.rule.attribute.table.TableMapperRuleAttribute;

import java.util.Collection;
import java.util.Collections;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.Map;

/**
 * Single table mapper rule attribute.
 */
public final class SingleTableMapperRuleAttribute implements TableMapperRuleAttribute {
    
    private final Collection<String> logicalTableNames;
    
    private final Map<String, Collection<String>> additionalTableNames = new CaseInsensitiveMap<>();
    
    public SingleTableMapperRuleAttribute(final Collection<Collection<DataNode>> singleTableDataNodes) {
        logicalTableNames = new CaseInsensitiveSet<>(singleTableDataNodes.size(), 1F);
        singleTableDataNodes.forEach(each -> addTableName(each.iterator().next().getTableName()));
    }
    
    void addTableName(final String tableName) {
        if (!logicalTableNames.add(tableName)) {
            additionalTableNames.computeIfAbsent(tableName, key -> new LinkedHashSet<>()).add(tableName);
        }
    }
    
    void removeTableName(final String tableName) {
        Collection<String> variants = additionalTableNames.get(tableName);
        if (null == variants) {
            logicalTableNames.remove(tableName);
            return;
        }
        if (!variants.remove(tableName)) {
            Iterator<String> iterator = variants.iterator();
            logicalTableNames.remove(tableName);
            logicalTableNames.add(iterator.next());
            iterator.remove();
        }
        if (variants.isEmpty()) {
            additionalTableNames.remove(tableName);
        }
    }
    
    @Override
    public Collection<String> getLogicTableNames() {
        return logicalTableNames;
    }
    
    @Override
    public Collection<String> getDistributedTableNames() {
        return Collections.emptySet();
    }
    
    @Override
    public Collection<String> getEnhancedTableNames() {
        return Collections.emptySet();
    }
}
